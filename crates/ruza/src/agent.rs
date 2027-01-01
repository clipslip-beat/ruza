use futures::StreamExt;
use std::sync::Arc;

use rig_agent::run::{
    AgentRun, InvalidToolCallAction, ModelTurn, ModelTurnOutcome, RunSpec, prepare_request,
};
use rig_core::{
    completion::{CompletionRequest, ToolDefinition},
    message::Message,
};

use crate::{Error, Result};

pub(crate) mod activity;
mod background;
pub(crate) mod checkpoint;
mod delegation;
mod guardrail;
pub(crate) mod helper;
pub(crate) mod input_review;
mod memory;
mod repeats;
pub(crate) mod response_cache;
pub(crate) mod selection;
pub(crate) mod step_summary;
use checkpoint::{
    CommittedState, RIG_VERSION, read_agent_state, reads_checkpoints_of, store_agent_state,
};
pub(crate) use delegation::CallKind;
use delegation::{delegate_input_schema, delegate_parameters};
use guardrail::{GuardrailState, ReviewPhase, ReviewState};

/// Synthetic tool name for structured output; the pinned AgentRun value and the advertised request must match.
const OUTPUT_TOOL: &str = "ruza_final";

pub(crate) fn safe_provider_error(error: rig_core::error::ProviderError) -> Error {
    use rig_core::error::ProviderError;
    let status = error
        .provider_response()
        .and_then(|response| response.status)
        .map(|status| status.as_u16());
    let (code, message) = match status {
        Some(400) => (
            crate::ErrorCode::ProviderError,
            "model provider rejected request (HTTP 400)",
        ),
        Some(401 | 403) => (
            crate::ErrorCode::ProviderAuth,
            "model provider authentication failed",
        ),
        Some(402) => (
            crate::ErrorCode::ProviderQuota,
            "model provider quota or balance exceeded",
        ),
        Some(404) => (
            crate::ErrorCode::ProviderError,
            "model provider endpoint or model not found (HTTP 404)",
        ),
        Some(405) => (
            crate::ErrorCode::ProviderError,
            "model provider rejected HTTP method (HTTP 405)",
        ),
        Some(422) => (
            crate::ErrorCode::ProviderError,
            "model provider rejected request parameters (HTTP 422)",
        ),
        Some(429) => (
            crate::ErrorCode::ProviderRateLimit,
            "model provider rate limit exceeded",
        ),
        Some(408 | 504) => (
            crate::ErrorCode::ProviderTimeout,
            "model provider request timed out",
        ),
        Some(500..=599) => (
            crate::ErrorCode::ProviderError,
            "model provider upstream server error (HTTP 5xx)",
        ),
        _ if matches!(error, ProviderError::InvalidAuthentication(_)) => (
            crate::ErrorCode::ProviderAuth,
            "model provider authentication failed",
        ),
        _ if matches!(error, ProviderError::Stalled(_)) => (
            crate::ErrorCode::ProviderTimeout,
            "model provider request timed out",
        ),
        _ if matches!(error, ProviderError::Truncated) => (
            crate::ErrorCode::ProviderError,
            "model provider stream ended unexpectedly before completion",
        ),
        _ if matches!(error, ProviderError::Http(_)) => (
            crate::ErrorCode::ProviderError,
            "model provider network connection failed",
        ),
        _ if matches!(error, ProviderError::Json(_) | ProviderError::Response(_)) => (
            crate::ErrorCode::ProviderError,
            "model provider returned an incompatible response format",
        ),
        _ if matches!(error, ProviderError::UnsupportedOption(_)) => (
            crate::ErrorCode::ProviderError,
            "model provider does not support a requested parameter",
        ),
        _ => (
            crate::ErrorCode::ProviderError,
            "model provider request failed",
        ),
    };
    Error::Provider { code, message }
}

/// Longest wait before a model call is sent again. A provider asking for more fails the call instead.
const MAX_RETRY_WAIT: std::time::Duration = std::time::Duration::from_secs(60);

/// Whether the same model request may be sent again after a failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ModelRetry {
    Never,
    /// Wait for a delay of our choosing.
    Backoff,
    /// Wait as long as the provider asked.
    After(std::time::Duration),
}

/// A failed model call: the sanitized error, and whether trying again makes sense.
#[derive(Debug)]
struct ModelCallError {
    error: Error,
    retry: ModelRetry,
}

impl From<Error> for ModelCallError {
    fn from(error: Error) -> Self {
        Self {
            error,
            retry: ModelRetry::Never,
        }
    }
}

impl From<rig_core::error::ProviderError> for ModelCallError {
    fn from(error: rig_core::error::ProviderError) -> Self {
        // An exhausted balance is reported as a 429 by some providers; waiting does not refill it.
        let out_of_quota = error
            .provider_response()
            .and_then(|response| response.machine_code())
            .is_some_and(|code| code == "insufficient_quota");
        let retry = if !error.is_retryable() || out_of_quota {
            ModelRetry::Never
        } else {
            error
                .provider_response_headers()
                .and_then(|headers| headers.get("retry-after")?.to_str().ok())
                .and_then(|value| parse_retry_after(value, chrono::Utc::now()))
                .map_or(ModelRetry::Backoff, ModelRetry::After)
        };
        Self {
            error: safe_provider_error(error),
            retry,
        }
    }
}

/// Reads `Retry-After` in either of its forms: seconds, or an HTTP date.
fn parse_retry_after(
    value: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Option<std::time::Duration> {
    let value = value.trim();
    if let Ok(seconds) = value.parse::<u64>() {
        return Some(std::time::Duration::from_secs(seconds));
    }
    let at = chrono::DateTime::parse_from_rfc2822(value).ok()?;
    // A moment already past means no further wait.
    Some((at.to_utc() - now).to_std().unwrap_or_default())
}

/// The wait before retry number `retry` (from 0), or `None` when the call should fail instead.
fn retry_wait(kind: ModelRetry, retry: u32) -> Option<std::time::Duration> {
    let wait = match kind {
        ModelRetry::Never => return None,
        ModelRetry::Backoff => std::time::Duration::from_secs(1 << retry.min(5)),
        ModelRetry::After(wait) => wait,
    };
    if wait > MAX_RETRY_WAIT {
        return None;
    }
    // Up to a quarter on top, so agents limited together do not all come back together.
    let jitter = uuid::Uuid::new_v4().as_u128() % 250;
    Some(wait + wait.mul_f64(jitter as f64 / 1000.0))
}

async fn wait_model<T>(
    shutdown: &tokio_util::sync::CancellationToken,
    timeout: std::time::Duration,
    request: impl std::future::Future<Output = Result<T>>,
) -> Option<Result<T>> {
    tokio::select! {
        biased;
        _ = shutdown.cancelled() => None,
        result = tokio::time::timeout(timeout, request) => {
            Some(result.unwrap_or_else(|_| Err(Error::Provider { code: crate::ErrorCode::ProviderTimeout, message:"model provider request timed out" })))
        }
    }
}

fn context_documents(
    memory: Option<&str>,
    retrieval: Option<&str>,
) -> Result<Vec<rig_core::completion::Document>> {
    let mut size = 0usize;
    let mut docs = Vec::new();
    for (kind, raw) in [("memory", memory), ("retrieval", retrieval)] {
        let Some(raw) = raw else { continue };
        size = size.saturating_add(raw.len());
        if size > crate::memory::MAX_PRIVATE_CONTEXT_BYTES {
            return Err(Error::Invalid("private context exceeds 16KB limit".into()));
        }
        let values: Vec<serde_json::Value> = serde_json::from_str(raw)?;
        for (index, value) in values.into_iter().enumerate() {
            let (id, text, props) = if kind == "memory" {
                let scope = value
                    .get("scope_kind")
                    .and_then(|v| v.as_str())
                    .unwrap_or("unknown");
                let scope_id = value.get("scope_id").and_then(|v| v.as_str()).unwrap_or("");
                if matches!(
                    scope,
                    crate::memory::OBSERVATION_SCOPE_KIND | "semantic_observations"
                ) {
                    if let Some(content) = value.get("content").and_then(|v| v.as_str()) {
                        docs.push(rig_core::completion::Document {
                            id: format!("{scope}:{scope_id}"),
                            text: content.to_owned(),
                            additional_props: Default::default(),
                        });
                    }
                    continue;
                }
                let text = value
                    .get("content")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| Error::Conflict("invalid working memory snapshot".into()))?;
                (
                    format!("memory:{scope}:{scope_id}"),
                    text.to_owned(),
                    std::collections::HashMap::from([(
                        "revision".into(),
                        value["revision"].to_string(),
                    )]),
                )
            } else {
                let reference = value
                    .get("reference")
                    .ok_or_else(|| Error::Conflict("invalid retrieval snapshot".into()))?;
                let text = value
                    .get("text")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| Error::Conflict("invalid retrieval snapshot".into()))?;
                (
                    format!("retrieval:{index}"),
                    text.to_owned(),
                    std::collections::HashMap::from([(
                        "reference".into(),
                        serde_json::to_string(reference)?,
                    )]),
                )
            };
            docs.push(rig_core::completion::Document {
                id,
                text,
                additional_props: props,
            });
        }
    }
    Ok(docs)
}

fn public_finish_reason(
    reason: Option<&rig_core::completion::FinishReason>,
) -> crate::FinishReason {
    use rig_core::completion::FinishReason;
    match reason {
        Some(FinishReason::Stop) => crate::FinishReason::Stop,
        Some(FinishReason::Length) => crate::FinishReason::Length,
        Some(FinishReason::ToolCalls) => crate::FinishReason::ToolCalls,
        Some(FinishReason::ContentFilter) => crate::FinishReason::ContentFilter,
        _ => crate::FinishReason::Unknown,
    }
}

/// The SDK stores each turn's processing phase; Rig state independently keeps tool calls paired with results.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct AgentCheckpoint {
    state: AgentRun,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    step: Option<AgentStepCheckpoint>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    guardrail: Option<GuardrailState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    context: Option<crate::context::ContextState>,
    /// The run's input while its reviewers have not accepted it yet; no model is called before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    unreviewed_input: Option<serde_json::Value>,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct AgentStepCheckpoint {
    turn: usize,
    rig_message_count: usize,
    input: EffectiveAgentRequest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    effective: Option<EffectiveAgentRequest>,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct EffectiveAgentRequest {
    instructions: String,
    messages: Vec<Arc<Message>>,
}

impl From<AgentRun> for AgentCheckpoint {
    fn from(state: AgentRun) -> Self {
        Self {
            state,
            step: None,
            guardrail: None,
            context: None,
            unreviewed_input: None,
        }
    }
}

impl std::ops::Deref for AgentCheckpoint {
    type Target = AgentRun;
    fn deref(&self) -> &Self::Target {
        &self.state
    }
}

impl std::ops::DerefMut for AgentCheckpoint {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.state
    }
}

impl EffectiveAgentRequest {
    fn project(&self) -> crate::processors::ProcessorRequest {
        use crate::processors::{ProcessorContent, ProcessorMessage, ProcessorRole};
        use rig_core::message::{AssistantContent, UserContent};
        let messages = self
            .messages
            .iter()
            .enumerate()
            .map(|(message_index, message)| {
                let preserved = |block_index| ProcessorContent::Preserved {
                    id: format!("message:{message_index}:block:{block_index}"),
                };
                let (role, content) = match &**message {
                    Message::System { content } => (
                        ProcessorRole::System,
                        vec![ProcessorContent::Text {
                            text: content.clone(),
                        }],
                    ),
                    Message::User { content } => (
                        ProcessorRole::User,
                        content
                            .iter()
                            .enumerate()
                            .map(|(i, block)| match block {
                                UserContent::Text(text) => ProcessorContent::Text {
                                    text: text.text.clone(),
                                },
                                _ => preserved(i),
                            })
                            .collect(),
                    ),
                    Message::Assistant(message) => (
                        ProcessorRole::Assistant,
                        message
                            .content
                            .iter()
                            .enumerate()
                            .map(|(i, block)| match block {
                                AssistantContent::Text(text) => ProcessorContent::Text {
                                    text: text.text.clone(),
                                },
                                _ => preserved(i),
                            })
                            .collect(),
                    ),
                };
                ProcessorMessage { role, content }
            })
            .collect();
        crate::processors::ProcessorRequest {
            instructions: self.instructions.clone(),
            messages,
        }
    }

    fn merge(&self, projected: crate::processors::ProcessorRequest) -> Result<Self> {
        use crate::processors::ProcessorContent;
        use rig_core::message::{AssistantContent, UserContent};
        let original = self.project();
        let invalid = || {
            Error::Invalid("processor must not alter message structure or non-text content".into())
        };
        if original.messages.len() != projected.messages.len() {
            return Err(invalid());
        }
        let mut messages = self.messages.clone();
        for (index, (before, after)) in original
            .messages
            .iter()
            .zip(&projected.messages)
            .enumerate()
        {
            if before.role != after.role || before.content.len() != after.content.len() {
                return Err(invalid());
            }
            let message = Arc::make_mut(&mut messages[index]);
            for (block_index, (before, after)) in
                before.content.iter().zip(&after.content).enumerate()
            {
                match (before, after) {
                    (
                        ProcessorContent::Preserved { id: before },
                        ProcessorContent::Preserved { id: after },
                    ) if before == after => {}
                    (ProcessorContent::Text { .. }, ProcessorContent::Text { text }) => {
                        match message {
                            Message::System { content } => *content = text.clone(),
                            Message::User { content } => {
                                let UserContent::Text(block) = &mut content[block_index] else {
                                    return Err(invalid());
                                };
                                block.text = text.clone();
                            }
                            Message::Assistant(message) => {
                                let AssistantContent::Text(block) =
                                    &mut message.content[block_index]
                                else {
                                    return Err(invalid());
                                };
                                block.text = text.clone();
                            }
                        }
                    }
                    _ => return Err(invalid()),
                }
            }
        }
        Ok(Self {
            instructions: projected.instructions,
            messages,
        })
    }
}

/// One turn of a scripted model response: optional text plus tool calls (text first, then calls).
///
/// Tool authorization follows the same request-preparation path as real models: only tools advertised
/// this turn are allowed, and calling an unadvertised tool is treated as invalid instead of bypassing checks.
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ScriptedTurn {
    pub text: Option<String>,
    pub tool_calls: Vec<ScriptedToolCall>,
}

/// Scripted tool call; `id` is the model-side call identifier and must be unique within a turn.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ScriptedToolCall {
    pub id: String,
    pub name: String,
    pub arguments: serde_json::Value,
}

impl ScriptedTurn {
    /// A turn that only returns text.
    pub fn text(text: impl Into<String>) -> Self {
        Self {
            text: Some(text.into()),
            tool_calls: Vec::new(),
        }
    }

    /// A turn that calls exactly one tool.
    pub fn tool_call(
        id: impl Into<String>,
        name: impl Into<String>,
        arguments: serde_json::Value,
    ) -> Self {
        Self::default().with_tool_call(id, name, arguments)
    }

    /// Appends a tool call.
    pub fn with_tool_call(
        mut self,
        id: impl Into<String>,
        name: impl Into<String>,
        arguments: serde_json::Value,
    ) -> Self {
        self.tool_calls.push(ScriptedToolCall {
            id: id.into(),
            name: name.into(),
            arguments,
        });
        self
    }
}

/// Concatenates segments in order: text is joined and tool calls are appended.
impl FromIterator<ScriptedTurn> for ScriptedTurn {
    fn from_iter<I: IntoIterator<Item = ScriptedTurn>>(parts: I) -> Self {
        let mut merged = ScriptedTurn::default();
        for part in parts {
            if let Some(text) = part.text {
                merged.text.get_or_insert_with(String::new).push_str(&text);
            }
            merged.tool_calls.extend(part.tool_calls);
        }
        merged
    }
}

impl ScriptedTurn {
    fn into_model_turn(self, policy: rig_agent::run::TurnPolicy) -> Result<ModelTurn> {
        use rig_core::message::{AssistantContent, ToolCall, ToolFunction, ToolName};
        let mut content = Vec::new();
        if let Some(text) = self.text {
            content.push(AssistantContent::text(text));
        }
        for call in self.tool_calls {
            let name = ToolName::new(call.name)
                .map_err(|_| Error::Invalid("invalid scripted tool name".into()))?;
            content.push(AssistantContent::ToolCall(ToolCall::from_wire(
                call.id,
                ToolFunction::new(name, call.arguments),
            )));
        }
        Ok(ModelTurn::new(
            rig_core::message::AssistantMessage::default(),
            content,
            rig_core::completion::Usage::default(),
            policy,
            serde_json::json!({"source":"scripted"}),
        ))
    }
}

/// Default concurrency limit for unguarded read-only tool batches within a single agent turn.
pub(crate) const DEFAULT_MAX_CONCURRENT_TOOLS: usize = 8;
/// Largest `max_steps` an Agent definition or configuration accepts.
pub const MAX_AGENT_STEPS: usize = 10_000;
/// Largest `max_concurrent_tools` an Agent definition accepts.
pub const MAX_CONCURRENT_TOOLS: usize = 256;

/// Providers supported by model routing: `(provider, default_api_key_env, default_base_url_env)`.
const ROUTER_PROVIDERS: &[(&str, &str, Option<&str>)] = &[
    ("openai", "OPENAI_API_KEY", Some("OPENAI_BASE_URL")),
    ("openai-chat", "OPENAI_API_KEY", Some("OPENAI_BASE_URL")),
    (
        "openai-compatible",
        "OPENAI_API_KEY",
        Some("OPENAI_BASE_URL"),
    ),
    ("anthropic", "ANTHROPIC_API_KEY", Some("ANTHROPIC_BASE_URL")),
    ("gemini", "GEMINI_API_KEY", Some("GEMINI_BASE_URL")),
    ("deepseek", "DEEPSEEK_API_KEY", Some("DEEPSEEK_BASE_URL")),
    (
        "openrouter",
        "OPENROUTER_API_KEY",
        Some("OPENROUTER_BASE_URL"),
    ),
    ("ollama", "OLLAMA_API_KEY", Some("OLLAMA_API_BASE_URL")),
    ("groq", "GROQ_API_KEY", Some("GROQ_BASE_URL")),
    ("mistral", "MISTRAL_API_KEY", Some("MISTRAL_BASE_URL")),
    ("xai", "XAI_API_KEY", Some("XAI_BASE_URL")),
    (
        "minimax",
        "MINIMAX_API_KEY",
        Some("MINIMAX_ANTHROPIC_API_BASE"),
    ),
    (
        "minimax-cn",
        "MINIMAX_API_KEY",
        Some("MINIMAX_ANTHROPIC_API_BASE"),
    ),
];

fn is_local_endpoint(url: &str) -> bool {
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

/// Model routing configuration: a `"provider/model"` string or an object with optional endpoint and credential overrides.
///
/// When `api_key` is omitted, `api_key_env` or the provider's default environment variable is read;
/// credentials never enter snapshots, events, or logs.
#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ModelRouterConfig {
    pub id: String,
    #[serde(default, alias = "apiKey", skip_serializing)]
    pub api_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key_env: Option<String>,
}

impl std::fmt::Debug for ModelRouterConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ModelRouterConfig")
            .field("id", &self.id)
            .field("api_key", &self.api_key.as_ref().map(|_| "<redacted>"))
            .field("base_url", &self.base_url)
            .field("api_key_env", &self.api_key_env)
            .finish()
    }
}

impl ModelRouterConfig {
    /// Creates a routed model configuration for `provider/model`.
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            api_key: None,
            base_url: None,
            api_key_env: None,
        }
    }

    /// Sets an explicit in-memory API key that is never written to snapshots or logs.
    pub fn with_api_key(mut self, api_key: impl Into<String>) -> Self {
        self.api_key = Some(api_key.into());
        self
    }

    /// Overrides the provider base URL.
    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = Some(base_url.into());
        self
    }

    /// Overrides the environment variable name consulted for the API key.
    pub fn with_api_key_env(mut self, api_key_env: impl Into<String>) -> Self {
        self.api_key_env = Some(api_key_env.into());
        self
    }

    /// Splits `provider/model`; rejects unsupported providers or malformed input.
    pub fn provider_model(&self) -> Result<(&str, &str)> {
        let (provider, model) = self
            .id
            .split_once('/')
            .filter(|(p, m)| !p.is_empty() && !m.is_empty())
            .ok_or_else(|| Error::Invalid("model ID must be provider/model".into()))?;
        if !ROUTER_PROVIDERS
            .iter()
            .any(|(name, _, _)| *name == provider)
        {
            return Err(Error::Invalid(format!(
                "unsupported model provider: {provider}"
            )));
        }
        Ok((provider, model))
    }

    pub(crate) fn validate(&self) -> Result<()> {
        self.provider_model()?;
        if self
            .base_url
            .as_deref()
            .is_some_and(|url| url.trim().is_empty())
        {
            return Err(Error::Invalid("model base_url must not be empty".into()));
        }
        if self
            .api_key_env
            .as_deref()
            .is_some_and(|env| env.trim().is_empty())
        {
            return Err(Error::Invalid("model api_key_env must not be empty".into()));
        }
        Ok(())
    }

    fn resolve_key(&self, provider: &str) -> Option<String> {
        if let Some(key) = self.api_key.clone().filter(|key| !key.is_empty()) {
            return Some(key);
        }
        if let Some(env) = self.api_key_env.as_deref().filter(|env| !env.is_empty()) {
            return std::env::var(env).ok().filter(|key| !key.is_empty());
        }
        let env = ROUTER_PROVIDERS
            .iter()
            .find(|(name, _, _)| *name == provider)?
            .1;
        std::env::var(env).ok().filter(|key| !key.is_empty())
    }

    fn resolve_base_url(&self, provider: &str) -> Option<String> {
        self.base_url
            .clone()
            .filter(|url| !url.trim().is_empty())
            .or_else(|| {
                let env = ROUTER_PROVIDERS
                    .iter()
                    .find(|(name, _, _)| *name == provider)?
                    .2?;
                std::env::var(env).ok().filter(|url| !url.trim().is_empty())
            })
    }

    /// Whether usable credentials exist (explicit, environment, or keyless local daemon); says nothing about upstream health or quota.
    pub fn has_credentials(&self) -> bool {
        self.provider_model()
            .is_ok_and(|(provider, _)| match provider {
                "ollama" => true,
                "openai-compatible" | "openai-chat" => {
                    self.resolve_key(provider).is_some()
                        || self
                            .resolve_base_url(provider)
                            .as_deref()
                            .is_some_and(is_local_endpoint)
                }
                _ => self.resolve_key(provider).is_some(),
            })
    }
}

/// Language model instance constructed by the host.
///
/// Currently built from a Rig model ([`LanguageModel::from_rig`]), the only public seam between the SDK and Rig;
/// hosts must bump the Agent version when model or transport semantics change.
#[derive(Clone)]
pub struct LanguageModel(rig_core::DynModel<rig_core::operation::Completion>);

impl LanguageModel {
    pub fn from_rig(model: impl Into<rig_core::DynModel<rig_core::operation::Completion>>) -> Self {
        Self(model.into())
    }
}

#[derive(Clone)]
pub enum AgentModel {
    /// Model routing: `"openai/..."`, `"anthropic/..."`, `"gemini/..."`, `"deepseek/..."`, `"ollama/..."`, etc.
    Router(ModelRouterConfig),
    /// Host-provided model instance; `id` is the `provider/model` identifier used in snapshots and catalogs.
    Instance { id: String, model: LanguageModel },
    /// Offline scripted model: returns preset content per turn for examples and tests, without network access.
    Scripted { turns: Vec<ScriptedTurn> },
    #[cfg(test)]
    TestPending,
    #[cfg(test)]
    TestControlled {
        gate: Arc<tokio::sync::Notify>,
        turn: Box<ModelTurn>,
    },
    #[cfg(test)]
    TestError { gate: Arc<tokio::sync::Notify> },
}

impl AgentModel {
    /// Routes by `provider/model`, reading credentials from the environment.
    pub fn router(id: impl Into<String>) -> Self {
        Self::Router(ModelRouterConfig::new(id))
    }

    /// Routes by `provider/model` with explicitly supplied credentials.
    pub fn router_with_key(id: impl Into<String>, api_key: impl Into<String>) -> Self {
        Self::Router(ModelRouterConfig::new(id).with_api_key(api_key))
    }

    /// Routes by `provider/model` with an explicit custom endpoint URL.
    pub fn router_with_base_url(id: impl Into<String>, base_url: impl Into<String>) -> Self {
        Self::Router(ModelRouterConfig::new(id).with_base_url(base_url))
    }

    /// Uses a host-constructed model instance.
    pub fn instance(id: impl Into<String>, model: LanguageModel) -> Self {
        Self::Instance {
            id: id.into(),
            model,
        }
    }

    /// Returns the model source and name without credentials or service endpoints.
    pub fn provider_model(&self) -> (&str, &str) {
        match self {
            Self::Router(config) => config.provider_model().unwrap_or(("invalid", &config.id)),
            Self::Instance { id, .. } => id.split_once('/').unwrap_or(("custom", id)),
            Self::Scripted { .. } => ("scripted", "offline"),
            #[cfg(test)]
            Self::TestPending => ("test", "pending"),
            #[cfg(test)]
            Self::TestError { .. } => ("test", "error"),
            #[cfg(test)]
            Self::TestControlled { .. } => ("test", "controlled"),
        }
    }

    /// `provider/model`, as events and usage totals name the model.
    fn label(&self) -> String {
        let (provider, model) = self.provider_model();
        format!("{provider}/{model}")
    }

    /// Whether the model is locally usable (routed models need credentials unless keyless local).
    pub fn available(&self) -> bool {
        match self {
            Self::Router(config) => config.has_credentials(),
            _ => true,
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        match self {
            Self::Router(config) => config.validate(),
            Self::Instance { id, .. } if id.trim().is_empty() => {
                Err(Error::Invalid("model instance ID must not be empty".into()))
            }
            _ => Ok(()),
        }
    }
}

#[derive(Clone)]
pub struct AgentDefinition {
    pub id: String,
    pub version: String,
    pub model: AgentModel,
    pub instructions: String,
    pub tools: Vec<String>,
    /// Host-authorized child Agent allowlist; registration freezes target address, exact version and definition digest.
    ///
    /// The model can only submit task text through `delegate_<alias>`; it cannot pick targets or escalate privileges.
    /// Delegation is single-level: delegated runs do not advertise these capabilities and cannot delegate further.
    pub delegates: Vec<crate::delegation::DelegateBinding>,
    /// What each delegate is for, by alias; the model reads it to decide whom to ask.
    pub delegate_descriptions: std::collections::BTreeMap<String, String>,
    pub max_steps: usize,
    /// Upper bound on unguarded read-only tools dispatched concurrently within one model turn.
    pub max_concurrent_tools: usize,
    pub model_settings: crate::ModelSettings,
    pub structured_output: Option<crate::StructuredOutput>,
    /// Upper bound for Ruza structural-validation retries; network retries are [`crate::ModelSettings::max_retries`].
    pub ruza_max_output_retries: usize,
    /// Candidate review retries allowed per logical model turn.
    pub max_processor_retries: usize,
    /// Processes the current input in order before the checkpoint is initialized.
    pub input_processors: Vec<crate::processors::ProcessorRef>,
    /// Processes output in order before final schema validation; output transforms suppress raw deltas.
    /// Also binds `ApiError` hooks, which run only on sanitized provider failures and never retry requests.
    pub output_processors: Vec<crate::processors::ProcessorRef>,
    /// Synchronous processors invoked on tool outputs (`ProcessorStage::ToolResult`).
    pub tool_result_processors: Vec<crate::processors::ProcessorRef>,
    /// Synchronous processors invoked on model turn projections (`ProcessorStage::LlmResponse`).
    pub llm_response_processors: Vec<crate::processors::ProcessorRef>,
    /// Token budget for each model request; see [`crate::ContextBudget`].
    pub context_budget: Option<crate::ContextBudget>,
    /// Reuse of replies to identical requests; see [`crate::ResponseCache`].
    pub response_cache: Option<crate::ResponseCache>,
    /// Models tried in order when the model before them fails before publishing any output,
    /// for example on rate limits, timeouts or provider outages.
    pub fallback_models: Vec<AgentModel>,
    /// Advertise only a search tool and the always-on tools; see [`crate::tool_search`].
    pub tool_search: Option<crate::ToolSearch>,
}

struct StreamSink<'a> {
    runtime: &'a crate::Runtime,
    run_id: &'a crate::RunId,
    node_id: &'a str,
    attempt_id: &'a str,
    message_id: &'a str,
    documents: Vec<rig_core::completion::Document>,
    has_final_output: bool,
    has_output_step: bool,
    has_llm_response: bool,
    has_strict_tools: bool,
}

impl StreamSink<'_> {
    async fn persist(&self, text: &str) -> Result<()> {
        self.runtime
            .persist_model_delta(
                self.run_id,
                self.node_id,
                self.attempt_id,
                self.message_id,
                text,
            )
            .await
    }
}

struct ModelReply {
    turn: ModelTurn,
    /// The [`AgentModel::label`] of the model that gave it.
    model: String,
    /// It was given earlier and reused, so this call used no tokens.
    cached: bool,
}

impl ModelReply {
    fn new(turn: ModelTurn, model: &AgentModel) -> Self {
        Self {
            turn,
            model: model.label(),
            cached: false,
        }
    }
}

/// The `usage` of a `step-finish` event: what the provider reported, or `null` for a reused reply.
fn step_usage(usage: &rig_core::completion::Usage, cached: bool) -> Result<serde_json::Value> {
    Ok(if cached {
        serde_json::Value::Null
    } else {
        serde_json::to_value(usage)?
    })
}

struct StreamTextPipeline<'a> {
    processors: &'a crate::processors::ProcessorRegistry,
    references: &'a [crate::processors::ProcessorRef],
    context: crate::processors::ProcessorContext,
}

impl StreamTextPipeline<'_> {
    fn process(&self, part_index: usize, text: String) -> Result<String> {
        let value = self.processors.process_bounded(
            &self.context,
            self.references,
            serde_json::to_value(crate::processors::StreamText { part_index, text })?,
            1024 * 1024,
        )?;
        Ok(
            serde_json::from_value::<crate::processors::StreamText>(value)
                .map_err(|_| Error::Invalid("invalid stream processor result".into()))?
                .text,
        )
    }

    fn finish(
        &self,
        turn: &mut ModelTurn,
        fragments: &std::collections::BTreeMap<usize, (String, String)>,
    ) -> Result<String> {
        let mut fallback = String::new();
        let mut total = 0usize;
        for (index, content) in turn.choice.iter_mut().enumerate() {
            let rig_core::message::AssistantContent::Text(text) = content else {
                if fragments.contains_key(&index) {
                    return Err(Error::Invalid(
                        "model stream text does not match final response".into(),
                    ));
                }
                continue;
            };
            let rewritten = if let Some((original, rewritten)) = fragments.get(&index) {
                if original != &text.text {
                    return Err(Error::Invalid(
                        "model stream text does not match final response".into(),
                    ));
                }
                rewritten.clone()
            } else if text.text.is_empty() {
                String::new()
            } else if fragments.is_empty() {
                let rewritten = self.process(index, text.text.clone())?;
                fallback.push_str(&rewritten);
                rewritten
            } else {
                return Err(Error::Invalid(
                    "model stream text does not match final response".into(),
                ));
            };
            total = total
                .checked_add(rewritten.len())
                .ok_or_else(|| Error::Invalid("processed output exceeds size limit".into()))?;
            if total > 1024 * 1024 {
                return Err(Error::Invalid("processed output exceeds size limit".into()));
            }
            if text.text != rewritten {
                // Replaying the original native text would bypass the transform on the next model turn.
                // Tool and reasoning blocks retain their native records and signatures unchanged.
                text.native = None;
                text.text = rewritten;
            }
        }
        if fragments.keys().any(|index| *index >= turn.choice.len()) {
            return Err(Error::Invalid(
                "model stream text does not match final response".into(),
            ));
        }
        Ok(fallback)
    }
}

impl AgentDefinition {
    pub fn new(id: impl Into<String>, version: impl Into<String>, model: AgentModel) -> Self {
        Self {
            id: id.into(),
            version: version.into(),
            model,
            instructions: String::new(),
            tools: Vec::new(),
            delegates: Vec::new(),
            delegate_descriptions: Default::default(),
            max_steps: 3,
            max_concurrent_tools: DEFAULT_MAX_CONCURRENT_TOOLS,
            model_settings: crate::ModelSettings::default(),
            structured_output: None,
            ruza_max_output_retries: 0,
            max_processor_retries: 0,
            input_processors: Vec::new(),
            output_processors: Vec::new(),
            tool_result_processors: Vec::new(),
            llm_response_processors: Vec::new(),
            context_budget: None,
            response_cache: None,
            fallback_models: Vec::new(),
            tool_search: None,
        }
    }
    /// Sets the Agent instructions sent to the model.
    pub fn with_instructions(mut self, instructions: impl Into<String>) -> Self {
        self.instructions = instructions.into();
        self
    }

    /// Binds host-registered tools; registering the Agent pins each tool's current version.
    pub fn with_tools<I, S>(mut self, tools: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.tools = tools.into_iter().map(Into::into).collect();
        self
    }

    /// Sets the child Agent allowlist, replacing previous bindings.
    ///
    /// Each binding must come from an exact version confirmed by the host; local static definitions can be built with
    /// [`crate::Registry::local_delegate_binding`]. Alias and tool-name conflicts are checked at registration.
    /// Tool approvals inside child runs remain independent; this grant does not allow recursive delegation or inherit parent permissions.
    pub fn with_delegates(mut self, delegates: Vec<crate::delegation::DelegateBinding>) -> Self {
        self.delegates = delegates;
        self
    }

    /// Tells the model what the delegate `alias` is for. Without it the model knows only the name.
    pub fn with_delegate_description(
        mut self,
        alias: impl Into<String>,
        description: impl Into<String>,
    ) -> Self {
        self.delegate_descriptions
            .insert(alias.into(), description.into());
        self
    }

    /// Configures pure input processors in order; each reference must be registered by the host first.
    pub fn with_input_processors(
        mut self,
        processors: Vec<crate::processors::ProcessorRef>,
    ) -> Self {
        self.input_processors = processors;
        self
    }

    /// Configures pure output processors in order; unprocessed text deltas are not published while processors exist.
    pub fn with_output_processors(
        mut self,
        processors: Vec<crate::processors::ProcessorRef>,
    ) -> Self {
        self.output_processors = processors;
        self
    }

    /// Configures synchronous tool-result processors (`ProcessorStage::ToolResult`) in order.
    pub fn with_tool_result_processors(
        mut self,
        processors: Vec<crate::processors::ProcessorRef>,
    ) -> Self {
        self.tool_result_processors = processors;
        self
    }

    /// Configures synchronous model-response processors (`ProcessorStage::LlmResponse`) in order.
    pub fn with_llm_response_processors(
        mut self,
        processors: Vec<crate::processors::ProcessorRef>,
    ) -> Self {
        self.llm_response_processors = processors;
        self
    }

    /// Configures the maximum number of unguarded read-only tools executed concurrently in one turn.
    /// Lets the model find tools by keyword instead of seeing every tool on every step.
    ///
    /// Useful with many tools (large MCP servers, plugin sets): requests stay small and the model
    /// is not distracted by irrelevant tools. `always` stay advertised throughout.
    pub fn with_tool_search(mut self, search: crate::ToolSearch) -> Self {
        self.tool_search = Some(search);
        self
    }

    /// Sets the models tried, in order, when a model call fails before any of its output was
    /// published. A fallback never replaces a reply that has started streaming.
    pub fn with_fallback_models(mut self, models: impl IntoIterator<Item = AgentModel>) -> Self {
        self.fallback_models = models.into_iter().collect();
        self
    }

    /// Keeps every model request within `budget`, eliding older tool output when it grows too large.
    pub fn with_context_budget(mut self, budget: crate::ContextBudget) -> Self {
        self.context_budget = Some(budget);
        self
    }

    /// Reuses the model's reply when a request is identical to one that led to a successful run:
    /// the same model, instructions, messages, documents, and tools.
    ///
    /// Off unless set. Good for repeated one-off questions, reruns, and tests; ongoing conversations
    /// rarely repeat a request. Reused calls cost nothing, count in
    /// [`UsageTotals::cached_calls`](crate::UsageTotals::cached_calls), and still take one model
    /// dispatch of a budget. Tools the reply calls run again, with their approvals.
    pub fn with_response_cache(mut self, cache: crate::ResponseCache) -> Self {
        self.response_cache = Some(cache);
        self
    }

    pub fn with_max_concurrent_tools(mut self, max_concurrent_tools: usize) -> Self {
        self.max_concurrent_tools = max_concurrent_tools;
        self
    }

    /// Configures the maximum model steps, per-step timeout in milliseconds and output token limit.
    pub fn with_limits(mut self, max_steps: usize, step_ms: u64, max_output_tokens: u64) -> Self {
        self.max_steps = max_steps;
        self.model_settings.timeout.step_ms = step_ms;
        self.model_settings.max_output_tokens = max_output_tokens;
        self
    }

    /// Configures the maximum number of model steps.
    pub fn with_max_steps(mut self, max_steps: usize) -> Self {
        self.max_steps = max_steps;
        self
    }

    /// Configures the supported model budget and per-step timeout.
    pub fn with_model_settings(mut self, model_settings: crate::ModelSettings) -> Self {
        self.model_settings = model_settings;
        self
    }

    /// Configures the final structured output schema.
    pub fn with_structured_output(mut self, structured_output: crate::StructuredOutput) -> Self {
        self.structured_output = Some(structured_output);
        self
    }

    /// Configures the review retry limit per logical turn; no automatic retry by default.
    pub fn with_max_processor_retries(mut self, retries: usize) -> Self {
        self.max_processor_retries = retries;
        self
    }

    pub(crate) fn start(&self, prompt: impl Into<Message>, has_final_output: bool) -> AgentRun {
        let run = AgentRun::new(prompt).max_turns(self.max_steps);
        if !has_final_output {
            let run = run.with_output_validation(
                self.structured_output
                    .as_ref()
                    .map(|output| output.schema.clone()),
                self.ruza_max_output_retries,
            );
            if self.structured_output.is_some() {
                run.with_output_tool_name(OUTPUT_TOOL)
            } else {
                run
            }
        } else {
            run
        }
    }

    async fn stream_model(
        &self,
        prompt: Arc<Message>,
        history: Vec<Arc<Message>>,
        tools: Vec<Arc<ToolDefinition>>,
        turn: usize,
        effective: Option<EffectiveAgentRequest>,
        sink: StreamSink<'_>,
    ) -> Result<ModelReply> {
        let sink = &sink;
        // The caller drops this call at the step timeout; a retry that cannot start by then is not worth waiting for.
        // `None` when the timeout is too long to represent.
        let deadline = tokio::time::Instant::now().checked_add(std::time::Duration::from_millis(
            self.model_settings.timeout.step_ms,
        ));
        let (instructions, prompt, history) = if let Some(mut request) = effective {
            let prompt = request.messages.pop().ok_or_else(|| {
                Error::Conflict("effective model request is missing messages".into())
            })?;
            (request.instructions, prompt, request.messages)
        } else {
            (self.instructions.clone(), prompt, history)
        };
        #[cfg(test)]
        if matches!(self.model, AgentModel::TestPending) {
            return std::future::pending().await;
        }
        #[cfg(test)]
        if let AgentModel::TestError { gate } = &self.model {
            gate.notified().await;
            return Err(Error::Internal("offline model failed".into()));
        }
        #[cfg(test)]
        if let AgentModel::TestControlled { gate, turn } = &self.model {
            gate.notified().await;
            return Ok(ModelReply::new((**turn).clone(), &self.model));
        }
        let mut spec = RunSpec::new();
        spec.preamble = Some(instructions);
        spec.static_context = sink.documents.clone();
        spec.max_tokens = Some(self.model_settings.max_output_tokens);
        spec.temperature = self.model_settings.temperature;
        if let Some(top_p) = self.model_settings.top_p {
            spec.options.top_p = Some(top_p);
        }
        // Writing a cache costs extra, so a one-shot call that nothing will follow does not ask for one.
        let cache_prompt = !tools.is_empty() || !history.is_empty();
        let strict_tools = sink.has_strict_tools
            || self
                .structured_output
                .as_ref()
                .is_some_and(|output| output.strict && !sink.has_final_output);
        if let Some(schema) = self.structured_output.as_ref().map(|output| &output.schema)
            && !sink.has_final_output
        {
            spec.output_schema = Some(
                serde_json::from_value(schema.clone())
                    .map_err(|_| Error::Invalid("invalid output schema".into()))?,
            );
            spec.output_mode = rig_agent::run::OutputMode::Tool;
            spec.output_tool_name = Some(OUTPUT_TOOL.into());
        }
        // The structured output tool name must match the name pinned by AgentRun; passing None makes Rig advertise
        // the default `final_result`, which this run cannot recognize after a real model call.
        let prepared = prepare_request(
            &spec,
            &Default::default(),
            (*prompt).clone(),
            &history,
            tools,
            spec.output_tool_name.as_deref(),
            None,
        )
        .map_err(|error| Error::Invalid(error.to_string()))?;
        let processors = &sink.runtime.inner.registry.processors;
        let stream_pipeline = if processors.has_stage(
            &self.output_processors,
            crate::processors::ProcessorStage::OutputStream,
        )? {
            let raw: String = sqlx::query_scalar("SELECT request FROM runs WHERE id=?")
                .bind(sink.run_id)
                .fetch_one(&sink.runtime.inner.pool)
                .await?;
            let request: crate::StartRun = serde_json::from_str(&raw)?;
            Some(StreamTextPipeline {
                processors,
                references: &self.output_processors,
                context: crate::processors::ProcessorContext {
                    run_id: sink.run_id.to_owned(),
                    node_instance_id: sink.node_id.to_owned(),
                    stage: crate::processors::ProcessorStage::OutputStream,
                    request_context: request.request_context,
                },
            })
        } else {
            None
        };
        if let AgentModel::Scripted { turns } = &self.model {
            let mut response = turns
                .get(turn.saturating_sub(1))
                .cloned()
                .ok_or_else(|| Error::Invalid("insufficient offline model responses".into()))?
                .into_model_turn(prepared.policy.clone())?;
            if let Some(pipeline) = &stream_pipeline {
                pipeline.finish(&mut response, &Default::default())?;
            }
            return Ok(ModelReply::new(response, &self.model));
        }
        let suppress_output =
            sink.has_final_output || sink.has_output_step || sink.has_llm_response;
        let slot = match &self.response_cache {
            Some(cache) => Some(
                cache
                    .slot(
                        sink.runtime,
                        sink.run_id,
                        sink.node_id,
                        &self.model,
                        strict_tools,
                        &prepared.request,
                    )
                    .await?,
            ),
            None => None,
        };
        if let Some(slot) = &slot
            && let Some(mut turn) = slot.load(&prepared.policy).await?
        {
            if let Some(pipeline) = &stream_pipeline {
                pipeline.finish(&mut turn, &Default::default())?;
            }
            if !suppress_output {
                for text in guardrail::text_batches(&guardrail::project(&turn)?.text) {
                    sink.persist(text).await?;
                }
            }
            return Ok(ModelReply {
                cached: true,
                ..ModelReply::new(turn, &self.model)
            });
        }
        // Fallback models get the same request when the previous model failed before any of its
        // output was published, so no partial reply is ever duplicated.
        // The last model has nobody to hand over to, so its passing failures are waited out instead.
        let mut model = &self.model;
        let mut fallbacks = 0;
        let mut retries = 0;
        loop {
            let emitted = std::sync::atomic::AtomicBool::new(false);
            let emitted = &emitted;
            let attempt: std::result::Result<_, ModelCallError> = async {
                let stream =
                    open_model_stream(model, prepared.request.clone(), strict_tools, cache_prompt)?;
                consume_model_stream_processed(
                    stream,
                    &prepared,
                    suppress_output,
                    stream_pipeline.as_ref(),
                    // Only the configured model's own reply is kept: a fallback's should not
                    // outlive the outage that called for it.
                    slot.as_ref().filter(|_| fallbacks == 0),
                    |text| async move {
                        emitted.store(true, std::sync::atomic::Ordering::Relaxed);
                        sink.persist(&text).await
                    },
                )
                .await
            }
            .await;
            let ModelCallError { error, retry } = match attempt {
                Ok(turn) => return Ok(ModelReply::new(turn, model)),
                Err(failure) => failure,
            };
            if !matches!(error, Error::Provider { .. })
                || emitted.load(std::sync::atomic::Ordering::Relaxed)
            {
                return Err(error);
            }
            if let Some(next) = self.fallback_models.get(fallbacks) {
                fallbacks += 1;
                tracing::warn!(error = %error, fallback = fallbacks, "model failed; trying the next fallback model");
                model = next;
                continue;
            }
            let wait = match retry_wait(retry, retries) {
                Some(wait)
                    if retries < self.model_settings.max_retries
                        && deadline.is_none_or(|deadline| {
                            tokio::time::Instant::now() + wait < deadline
                        }) =>
                {
                    wait
                }
                _ => return Err(error),
            };
            retries += 1;
            tracing::warn!(error = %error, retry = retries, wait_ms = wait.as_millis() as u64, "model failed; trying again");
            tokio::time::sleep(wait).await;
        }
    }
}

/// Opens a streaming completion with one model.
fn open_model_stream(
    model: &AgentModel,
    request: CompletionRequest,
    strict_tools: bool,
    cache_prompt: bool,
) -> std::result::Result<rig_core::streaming::CompletionStream, ModelCallError> {
    let stream = match model {
        AgentModel::Router(config) => {
            let (provider, model) = config.provider_model()?;
            let require_key = || {
                config.resolve_key(provider).ok_or(Error::Provider {
                    code: crate::ErrorCode::ProviderAuth,
                    message: "model provider credentials are not configured",
                })
            };
            match provider {
                "openai" => {
                    let mut cfg = rig_core::providers::openai::OpenAIConfig::new(require_key()?);
                    if let Some(base_url) = config.resolve_base_url(provider) {
                        cfg = cfg.with_base_url(base_url);
                    }
                    let mut client_model = cfg.client().responses(model.to_owned());
                    if strict_tools {
                        client_model.wire.strict_tools = true;
                    }
                    client_model.stream(request)
                }
                "openai-chat" | "openai-compatible" => {
                    const OPENAI_COMPATIBLE_DIALECT: rig_core::providers::openai::wire::Dialect =
                        rig_core::providers::openai::wire::Dialect::gateway(
                            "openai-compatible",
                            "https://api.openai.com/v1",
                            "OPENAI_API_KEY",
                        )
                        .with_quirks(
                            rig_core::providers::openai::wire::Quirks::openai()
                                .done_without_finish_reason(),
                        );
                    let base_url = config.resolve_base_url(provider);
                    let build_cfg = |key: String| {
                        if provider == "openai-compatible" {
                            rig_core::providers::openai::OpenAIConfig::with_key(
                                &OPENAI_COMPATIBLE_DIALECT,
                                key,
                            )
                        } else {
                            rig_core::providers::openai::OpenAIConfig::new(key)
                        }
                    };
                    let mut cfg = match config.resolve_key(provider) {
                        Some(key) => build_cfg(key),
                        None if base_url.as_deref().is_some_and(is_local_endpoint) => {
                            let mut cfg = build_cfg(String::new());
                            cfg.auth = rig_core::providers::openai::wire::Auth::OptionalBearer;
                            cfg
                        }
                        None => {
                            return Err(Error::Provider {
                                code: crate::ErrorCode::ProviderAuth,
                                message: "model provider credentials are not configured",
                            }
                            .into());
                        }
                    };
                    if let Some(base_url) = base_url {
                        cfg = cfg.with_base_url(base_url);
                    }
                    let mut client_model = cfg.client().chat(model.to_owned());
                    if strict_tools {
                        client_model.wire.strict_tools = true;
                    }
                    client_model.stream(request)
                }
                "anthropic" => {
                    let mut cfg =
                        rig_core::providers::anthropic::AnthropicConfig::new(require_key()?);
                    if let Some(base_url) = config.resolve_base_url(provider) {
                        cfg = cfg.with_base_url(base_url);
                    }
                    let mut client_model = cfg.client().completion(model.to_owned());
                    if strict_tools {
                        client_model.wire.strict_tools = true;
                    }
                    // Anthropic caches only the prefix a request marks.
                    client_model.wire.prompt_caching = cache_prompt;
                    client_model.stream(request)
                }
                "gemini" => {
                    let mut cfg = rig_core::providers::gemini::GeminiConfig::new(require_key()?);
                    if let Some(base_url) = config.resolve_base_url(provider) {
                        cfg = cfg.with_base_url(base_url);
                    }
                    cfg.client().completion(model.to_owned()).stream(request)
                }
                "deepseek" => {
                    let mut cfg = rig_core::providers::openai::OpenAIConfig::with_key(
                        &rig_core::providers::openai::wire::DEEPSEEK,
                        require_key()?,
                    );
                    if let Some(base_url) = config.resolve_base_url(provider) {
                        cfg = cfg.with_base_url(base_url);
                    }
                    let mut client_model = cfg.client().chat(model.to_owned());
                    if strict_tools {
                        client_model.wire.strict_tools = true;
                    }
                    client_model.stream(request)
                }
                "openrouter" => {
                    let mut cfg = rig_core::providers::openai::OpenAIConfig::with_key(
                        &rig_core::providers::openai::wire::OPENROUTER,
                        require_key()?,
                    );
                    if let Some(base_url) = config.resolve_base_url(provider) {
                        cfg = cfg.with_base_url(base_url);
                    }
                    let mut client_model = cfg.client().chat(model.to_owned());
                    if strict_tools {
                        client_model.wire.strict_tools = true;
                    }
                    client_model.stream(request)
                }
                "ollama" => {
                    let mut cfg = rig_core::providers::ollama::OllamaConfig::new();
                    if let Some(base_url) = config.resolve_base_url(provider) {
                        cfg = cfg.with_base_url(base_url);
                    }
                    if let Some(key) = config.resolve_key(provider) {
                        cfg = cfg.with_api_key(key);
                    }
                    let mut client_model = cfg.client().completion(model.to_owned());
                    if strict_tools {
                        client_model.wire.strict_tools = true;
                    }
                    client_model.stream(request)
                }
                "groq" => {
                    let mut cfg = rig_core::providers::openai::OpenAIConfig::with_key(
                        &rig_core::providers::openai::wire::GROQ,
                        require_key()?,
                    );
                    if let Some(base_url) = config.resolve_base_url(provider) {
                        cfg = cfg.with_base_url(base_url);
                    }
                    let mut client_model = cfg.client().chat(model.to_owned());
                    if strict_tools {
                        client_model.wire.strict_tools = true;
                    }
                    client_model.stream(request)
                }
                "mistral" => {
                    let mut cfg = rig_core::providers::openai::OpenAIConfig::with_key(
                        &rig_core::providers::openai::wire::MISTRAL,
                        require_key()?,
                    );
                    if let Some(base_url) = config.resolve_base_url(provider) {
                        cfg = cfg.with_base_url(base_url);
                    }
                    let mut client_model = cfg.client().chat(model.to_owned());
                    if strict_tools {
                        client_model.wire.strict_tools = true;
                    }
                    client_model.stream(request)
                }
                "xai" => {
                    let mut cfg = rig_core::providers::openai::OpenAIConfig::with_key(
                        &rig_core::providers::xai::DIALECT,
                        require_key()?,
                    );
                    if let Some(base_url) = config.resolve_base_url(provider) {
                        cfg = cfg.with_base_url(base_url);
                    }
                    let mut client_model = cfg.client().responses(model.to_owned());
                    if strict_tools {
                        client_model.wire.strict_tools = true;
                    }
                    client_model.stream(request)
                }
                _ => {
                    let default_base = if provider == "minimax-cn" {
                        rig_core::providers::minimax::CHINA_ANTHROPIC_API_BASE_URL
                    } else {
                        rig_core::providers::minimax::GLOBAL_ANTHROPIC_API_BASE_URL
                    };
                    let base = config
                        .resolve_base_url(provider)
                        .unwrap_or_else(|| default_base.to_owned());
                    let mut client_model =
                        rig_core::providers::anthropic::AnthropicConfig::with_key(
                            &rig_core::providers::anthropic::wire::MINIMAX,
                            require_key()?,
                        )
                        .with_base_url(base)
                        .client()
                        .completion(model.to_owned());
                    if strict_tools {
                        client_model.wire.strict_tools = true;
                    }
                    client_model.stream(request)
                }
            }
        }
        AgentModel::Instance { model, .. } => model.0.stream(request),
        AgentModel::Scripted { .. } => {
            return Err(Error::Invalid("scripted models cannot be streamed".into()).into());
        }
        #[cfg(test)]
        AgentModel::TestPending
        | AgentModel::TestControlled { .. }
        | AgentModel::TestError { .. } => unreachable!(),
    }?;
    Ok(stream)
}

#[cfg(test)]
async fn consume_model_stream<F, Fut>(
    stream: rig_core::streaming::CompletionStream,
    prepared: &rig_agent::run::PreparedRequest,
    suppress_output: bool,
    emit: F,
) -> Result<ModelTurn>
where
    F: FnMut(String) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    consume_model_stream_processed(stream, prepared, suppress_output, None, None, emit)
        .await
        .map_err(|failure| failure.error)
}

async fn consume_model_stream_processed<F, Fut>(
    mut stream: rig_core::streaming::CompletionStream,
    prepared: &rig_agent::run::PreparedRequest,
    suppress_output: bool,
    pipeline: Option<&StreamTextPipeline<'_>>,
    slot: Option<&response_cache::Slot<'_>>,
    mut emit: F,
) -> std::result::Result<ModelTurn, ModelCallError>
where
    F: FnMut(String) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    let mut assembler = rig_agent::run::StreamedTurnAssembler::new(prepared.policy.clone());
    let mut batch = String::new();
    let mut raw_output_bytes = 0usize;
    let mut processed_bytes = 0usize;
    let mut streamed_text = String::new();
    let mut fragments = std::collections::BTreeMap::<usize, (String, String)>::new();
    let mut deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(32);
    loop {
        let item = tokio::select! {
            item = stream.next() => match item { Some(item) => item?, None => break },
            _ = tokio::time::sleep_until(deadline), if !batch.is_empty() => {
                emit(std::mem::take(&mut batch)).await?;
                continue;
            }
        };
        let event = assembler.ingest(&item)?;
        if matches!(event, rig_agent::run::StreamedTurnEvent::InvalidToolCall(_)) {
            // The rest of the reply is still read; `accept_turn` refuses the call.
            assembler.keep_pending_cut_off();
        }
        if let rig_core::streaming::Item::Event(rig_core::streaming::StreamEvent::Text {
            text,
            part,
        }) = item
        {
            if suppress_output || pipeline.is_some() {
                raw_output_bytes = raw_output_bytes
                    .checked_add(text.len())
                    .ok_or_else(|| Error::Invalid("raw output exceeds size limit".into()))?;
                if raw_output_bytes > 1024 * 1024 {
                    return Err(Error::Invalid("raw output exceeds size limit".into()).into());
                }
            }
            let text = if let Some(pipeline) = pipeline {
                let rewritten = pipeline.process(part.index(), text.clone())?;
                processed_bytes = processed_bytes
                    .checked_add(rewritten.len())
                    .ok_or_else(|| Error::Invalid("processed output exceeds size limit".into()))?;
                if processed_bytes > 1024 * 1024 {
                    return Err(Error::Invalid("processed output exceeds size limit".into()).into());
                }
                let entry = fragments.entry(part.index()).or_default();
                entry.0.push_str(&text);
                entry.1.push_str(&rewritten);
                streamed_text.push_str(&rewritten);
                rewritten
            } else {
                text
            };
            if suppress_output {
                continue;
            }
            for ch in text.chars() {
                if batch.is_empty() {
                    deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(32);
                }
                if batch.len() + ch.len_utf8() > 4096 {
                    emit(std::mem::take(&mut batch)).await?;
                    deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(32);
                }
                batch.push(ch);
            }
        }
    }
    let response = stream.finish().await?;
    let mut turn = ModelTurn::from_policy(&response, prepared.policy.clone());
    if let Some(slot) = slot
        && let Err(error) = slot.store(&turn).await
    {
        tracing::warn!(error = %error, "model reply could not be cached");
    }
    if let Some(pipeline) = pipeline {
        let fallback = pipeline.finish(&mut turn, &fragments)?;
        if !fragments.is_empty() {
            let canonical_text: String = turn
                .choice
                .iter()
                .filter_map(|content| match content {
                    rig_core::message::AssistantContent::Text(text) => Some(text.text.as_str()),
                    _ => None,
                })
                .collect();
            if canonical_text != streamed_text {
                return Err(Error::Invalid(
                    "model stream text order does not match final response".into(),
                )
                .into());
            }
        }
        if !suppress_output && !fallback.is_empty() {
            // Providers that only return a finalized text block still pass through the same callback.
            let mut chunk = String::new();
            for ch in fallback.chars() {
                if chunk.len() + ch.len_utf8() > 4096 {
                    emit(std::mem::take(&mut chunk)).await?;
                }
                chunk.push(ch);
            }
            if !chunk.is_empty() {
                emit(chunk).await?;
            }
        }
    }
    if !batch.is_empty() {
        emit(batch).await?;
    }
    let _assembled = assembler.finish(&response);
    Ok(turn)
}

/// Removes blank lines at the end of what a model says before it calls a tool.
///
/// Templates of chat models add a line break of their own before a call. The model then sees one
/// more blank line at every step and repeats that, until some write nothing but blank lines.
fn drop_blank_ends(choice: &mut Vec<rig_core::message::AssistantContent>) {
    use rig_core::message::AssistantContent::{Text, ToolCall};
    if !choice.iter().any(|it| matches!(it, ToolCall(_))) {
        return;
    }
    choice.retain_mut(|it| {
        let Text(text) = it else { return true };
        // What a provider wants back unchanged stays as it is.
        if text.native.is_none() {
            text.text.truncate(text.text.trim_end().len());
        }
        !text.text.is_empty() || text.native.is_some()
    });
}

/// Takes in a model's reply. If it calls a tool the agent may not use, none of its calls run: the
/// model reads why and can answer again. Returns a `ruza-tool-invalid` payload per refused call.
fn accept_turn(state: &mut AgentRun, mut turn: ModelTurn) -> Result<Vec<serde_json::Value>> {
    const MAX_NAME_CHARS: usize = 128;
    const UNUSABLE: Error = Error::Provider {
        code: crate::ErrorCode::ProviderError,
        message: "model response cannot be processed or contains unauthorized tools",
    };
    let mut refused = Vec::new();
    // The state keeps what it is given for every request of the run, and nothing reads this.
    turn.raw = serde_json::Value::Null;
    drop_blank_ends(&mut turn.choice);
    let mut outcome = state.model_response(turn).map_err(|_| UNUSABLE)?;
    while let ModelTurnOutcome::NeedsResolution(call) = outcome {
        let tool_id: String = call.tool_name.chars().take(MAX_NAME_CHARS).collect();
        let reason = format!(
            "There is no tool `{tool_id}` for you to use. Call only the tools you were given, or answer without one."
        );
        refused.push(serde_json::json!({
            "tool_call_id": call.tool_call_id.map(|id| id.to_string()),
            "tool_id": tool_id,
            "reason": reason,
        }));
        outcome = state
            .resolve_invalid_tool_call(InvalidToolCallAction::skip(reason))
            .map_err(|_| UNUSABLE)?;
    }
    Ok(refused)
}

pub(crate) fn agent_model_snapshot(model: &AgentModel) -> serde_json::Value {
    match model {
        // Keep the snapshot JSON byte-identical to the pre-rename form so stored definitions are not seen as changed.
        AgentModel::Router(config) => {
            let mut snapshot = match config.provider_model() {
                Ok(("minimax", model)) => {
                    serde_json::json!({"provider":"minimax","model":model,"region":"Global"})
                }
                Ok(("minimax-cn", model)) => {
                    serde_json::json!({"provider":"minimax","model":model,"region":"China"})
                }
                Ok((provider, model)) => serde_json::json!({"provider":provider,"model":model}),
                Err(_) => serde_json::json!({"provider":"invalid","model":config.id}),
            };
            if let Some(base_url) = config.base_url.as_ref().filter(|url| !url.is_empty()) {
                snapshot["base_url"] = serde_json::json!(base_url);
            }
            if let Some(api_key_env) = config.api_key_env.as_ref().filter(|env| !env.is_empty()) {
                snapshot["api_key_env"] = serde_json::json!(api_key_env);
            }
            snapshot
        }
        AgentModel::Instance { id, .. } => {
            let (provider, model) = id.split_once('/').unwrap_or(("custom", id));
            serde_json::json!({"provider":provider,"model":model})
        }
        AgentModel::Scripted { turns } => {
            serde_json::json!({"provider":"scripted","turns":turns})
        }
        #[cfg(test)]
        AgentModel::TestPending => serde_json::json!({"provider":"test_pending"}),
        #[cfg(test)]
        AgentModel::TestError { .. } => serde_json::json!({"provider":"test_error"}),
        #[cfg(test)]
        AgentModel::TestControlled { turn, .. } => {
            serde_json::json!({"provider":"test_controlled","turn":turn})
        }
    }
}

impl crate::Registry {
    pub(crate) fn agent_definition_snapshot_version(
        &self,
        id: &str,
        version: &str,
    ) -> Result<serde_json::Value> {
        let agent = self
            .agent_version(id, version)
            .ok_or_else(|| Error::Conflict("agent definition version not found".into()))?;
        let bindings = self.agent_bindings(id, version)?;
        let model = agent_model_snapshot(&agent.model);
        let tools = agent
            .tools
            .iter()
            .map(|id| {
                let version = bindings
                    .get(id)
                    .ok_or_else(|| Error::Conflict("tool version binding not found".into()))?;
                self.tool_version(id, version)
                    .ok_or_else(|| Error::Conflict("tool definition version not found".into()))?
                    .snapshot()
            })
            .collect::<Result<Vec<_>>>()?;
        let mut snapshot = serde_json::json!({"id":agent.id,"version":agent.version,"model":model,"instructions":agent.instructions,"max_steps":agent.max_steps,"model_settings":agent.model_settings,"structured_output":agent.structured_output,"ruza_max_output_retries":agent.ruza_max_output_retries,"input_processors":self.processors.snapshot(&agent.input_processors)?,"output_processors":self.processors.snapshot(&agent.output_processors)?,"tools":tools});
        if agent.max_processor_retries != 0 {
            snapshot["max_processor_retries"] = serde_json::json!(agent.max_processor_retries);
        }
        if agent.max_concurrent_tools != DEFAULT_MAX_CONCURRENT_TOOLS {
            snapshot["max_concurrent_tools"] = serde_json::json!(agent.max_concurrent_tools);
        }
        if !agent.tool_result_processors.is_empty() {
            snapshot["tool_result_processors"] =
                serde_json::to_value(self.processors.snapshot(&agent.tool_result_processors)?)?;
        }
        if !agent.llm_response_processors.is_empty() {
            snapshot["llm_response_processors"] =
                serde_json::to_value(self.processors.snapshot(&agent.llm_response_processors)?)?;
        }
        if !agent.delegates.is_empty() {
            snapshot["delegates"] = serde_json::to_value(&agent.delegates)?;
        }
        if !agent.delegate_descriptions.is_empty() {
            snapshot["delegate_descriptions"] = serde_json::to_value(&agent.delegate_descriptions)?;
        }
        if let Some(budget) = &agent.context_budget {
            snapshot["context_budget"] = serde_json::to_value(budget)?;
        }
        if let Some(cache) = &agent.response_cache {
            snapshot["response_cache"] = serde_json::to_value(cache)?;
        }
        if !agent.fallback_models.is_empty() {
            snapshot["fallback_models"] = serde_json::Value::Array(
                agent
                    .fallback_models
                    .iter()
                    .map(agent_model_snapshot)
                    .collect(),
            );
        }
        if let Some(search) = &agent.tool_search {
            snapshot["tool_search"] = serde_json::to_value(search)?;
        }
        Ok(snapshot)
    }
}

impl crate::Runtime {
    async fn wait_agent_stop(&self, run_id: &crate::RunId) -> Result<()> {
        // Subscribe before reading the persisted stop intent so notifications between commit and wait are not lost.
        let mut notify = self.watch_run(run_id);
        loop {
            if self.inner.shutdown.is_cancelled() {
                return Ok(());
            }
            let exists: Option<i64> =
                sqlx::query_scalar("SELECT 1 FROM run_controls WHERE run_id=?")
                    .bind(run_id)
                    .fetch_optional(&self.inner.pool)
                    .await?;
            if exists.is_some() {
                return Ok(());
            }
            tokio::select! {
                _ = self.inner.shutdown.cancelled() => return Ok(()),
                open = notify.changed() => if !open {
                    return Err(Error::Internal("run event subscription closed".into()));
                },
            }
        }
    }

    async fn persist_model_delta(
        &self,
        run_id: &crate::RunId,
        node_id: &str,
        attempt_id: &str,
        message_id: &str,
        text: &str,
    ) -> Result<()> {
        use sqlx::Row;
        let _guard = self.inner.gate.lock().await;
        let mut run = self.get_run(run_id).await?;
        let row = sqlx::query(
            "SELECT attempt_id,message_id FROM agent_attempts WHERE node_instance_id=? AND run_id=?",
        )
        .bind(node_id)
        .bind(run_id)
        .fetch_optional(&self.inner.pool)
        .await?;
        let stop: Option<i64> = sqlx::query_scalar("SELECT 1 FROM run_controls WHERE run_id=?")
            .bind(run_id)
            .fetch_optional(&self.inner.pool)
            .await?;
        if self.inner.shutdown.is_cancelled()
            || stop.is_some()
            || !matches!(
                run.status,
                crate::RunStatus::Running
                    | crate::RunStatus::Suspended
                    | crate::RunStatus::OutcomeUnknown
            )
            || row.as_ref().map(|r| r.get::<String, _>(0)) != Some(attempt_id.to_owned())
            || row.as_ref().map(|r| r.get::<String, _>(1)) != Some(message_id.to_owned())
        {
            return Err(Error::Conflict("model request terminated".into()));
        }
        let mut tx = self.begin_write().await?;
        Self::save(
            &mut tx,
            &mut run,
            crate::EventKind::TextDelta,
            serde_json::json!({"message_id":message_id,"attempt_id":attempt_id,"text":text}),
        )
        .await?;
        tx.commit().await?;
        self.wake();
        Ok(())
    }

    async fn complete_memory_tool(
        &self,
        run: &mut crate::Run,
        node_id: &str,
        call_id: &crate::CallId,
        attempt_id: &str,
        state: &mut AgentCheckpoint,
        exec: rig_agent::run::ExecCall,
    ) -> Result<()> {
        use crate::runtime::{decode, encode};
        use rig_core::tool::{ToolExecutionError, ToolOutput, ToolResult};
        use sqlx::Row;
        let mut tx = self.begin_write().await?;
        let row = sqlx::query("SELECT input,tool_id,version FROM calls WHERE id=? AND run_id=? AND node_instance_id=? AND status='started' AND current_attempt_id=?")
            .bind(call_id).bind(&run.id).bind(node_id).bind(attempt_id).fetch_optional(&mut *tx).await?
            .ok_or_else(|| Error::Conflict("working memory tool attempt has changed".into()))?;
        let saved: serde_json::Value = decode(row.get(0))?;
        let tool_id: String = row.get(1);
        let version: String = row.get(2);
        let tool = self
            .inner
            .registry
            .tool_version(&tool_id, &version)
            .ok_or_else(|| Error::Conflict("working memory tool definition not found".into()))?;
        let crate::registry::ToolExecution::WorkingMemoryUpdate { target } = tool.execution else {
            return Err(Error::Conflict("tool type does not match expected".into()));
        };
        let input: crate::memory::MemoryUpdateInput = serde_json::from_value(saved)
            .map_err(|_| Error::Invalid("invalid working memory tool input".into()))?;
        let row = sqlx::query("SELECT data FROM threads WHERE id=?")
            .bind(&run.thread_id)
            .fetch_one(&mut *tx)
            .await?;
        let thread: crate::Thread = decode(row.get(0))?;
        let scope = crate::memory::MemoryScope {
            resource_id: thread.resource_id.clone(),
            thread_id: match target {
                crate::memory::WorkingMemoryTarget::Thread => Some(thread.id.clone()),
                crate::memory::WorkingMemoryTarget::Resource => None,
            },
        };
        let update = async {
            scope.ensure_writable().map_err(|error| match error {
                Error::Conflict(_) => Error::NotFound("working memory scope unavailable".into()),
                error => error,
            })?;
            let revision = input
                .expected_revision
                .checked_add(1)
                .filter(|revision| *revision <= i64::MAX as u64)
                .ok_or_else(|| Error::Invalid("invalid version number".into()))?;
            let view =
                memory::prepare_memory_view(&mut tx, &run.id, &scope, revision, &input.content)
                    .await?;
            let memory = crate::memory::update_for_run_in_tx(
                &mut tx,
                &run.id,
                Some(&thread),
                &scope,
                input.expected_revision,
                &input.content,
            )
            .await?;
            Ok::<_, Error>((memory, view))
        }
        .await;
        let (result, output, error) = match update {
            Ok((memory, view)) => {
                sqlx::query("UPDATE run_contexts SET memory_snapshot=? WHERE run_id=?")
                    .bind(view)
                    .bind(&run.id)
                    .execute(&mut *tx)
                    .await?;
                let output = serde_json::to_value(memory)?;
                crate::schema::validate(&tool.definition.output_schema, &output)?;
                (
                    ToolResult::success(ToolOutput::text(encode(&output)?)),
                    Some(output),
                    None,
                )
            }
            Err(Error::Conflict(_)) => {
                let error = crate::ErrorBody {
                    code: crate::ErrorCode::MemoryRevisionConflict,
                    message: "working memory version conflict".into(),
                };
                (
                    ToolResult::failed(ToolExecutionError::other(error.message.clone())),
                    None,
                    Some(error),
                )
            }
            Err(Error::NotFound(_)) => {
                let error = crate::ErrorBody {
                    code: crate::ErrorCode::MemoryScopeDenied,
                    message: "working memory scope unavailable".into(),
                };
                (
                    ToolResult::failed(ToolExecutionError::permission_denied(
                        error.message.clone(),
                    )),
                    None,
                    Some(error),
                )
            }
            Err(Error::Invalid(_)) => {
                let error = crate::ErrorBody {
                    code: crate::ErrorCode::MemoryInvalidInput,
                    message: "invalid working memory input".into(),
                };
                (
                    ToolResult::failed(ToolExecutionError::invalid_args(error.message.clone())),
                    None,
                    Some(error),
                )
            }
            Err(error) => return Err(error),
        };
        state.answer(exec.answer(result)).map_err(|_| {
            Error::Internal("working memory tool result could not be committed".into())
        })?;
        let status = if error.is_some() {
            "failed"
        } else {
            "completed"
        };
        let updated = sqlx::query("UPDATE calls SET status=?,output=? WHERE id=? AND status='started' AND current_attempt_id=?")
            .bind(status).bind(output.as_ref().map(encode).transpose()?).bind(call_id).bind(attempt_id).execute(&mut *tx).await?;
        if updated.rows_affected() != 1 {
            return Err(Error::Conflict(
                "working memory tool attempt has changed".into(),
            ));
        }
        sqlx::query("UPDATE agent_snapshots SET snapshot=? WHERE node_instance_id=? AND run_id=?")
            .bind(store_agent_state(&mut tx, node_id, state).await?)
            .bind(node_id)
            .bind(&run.id)
            .execute(&mut *tx)
            .await?;
        Self::sync_attempt(&mut tx, call_id, status, error.as_ref()).await?;
        Self::save(
            &mut tx,
            run,
            crate::EventKind::ToolResult,
            serde_json::json!({"call_id":call_id,"output":output,"error":error}),
        )
        .await?;
        tx.commit().await?;
        #[cfg(feature = "test-hooks")]
        crate::runtime::test_commit_barrier().await?;
        self.wake();
        Ok(())
    }
}

fn parse_image_media_type(value: &str) -> Result<rig_core::message::ImageMediaType> {
    use rig_core::message::ImageMediaType;
    match value.trim().to_ascii_lowercase().as_str() {
        "image/png" | "png" => Ok(ImageMediaType::PNG),
        "image/jpeg" | "image/jpg" | "jpeg" | "jpg" => Ok(ImageMediaType::JPEG),
        "image/gif" | "gif" => Ok(ImageMediaType::GIF),
        "image/webp" | "webp" => Ok(ImageMediaType::WEBP),
        "image/heic" | "heic" => Ok(ImageMediaType::HEIC),
        "image/heif" | "heif" => Ok(ImageMediaType::HEIF),
        "image/svg+xml" | "svg" => Ok(ImageMediaType::SVG),
        other => Err(Error::Invalid(format!(
            "unsupported image media_type: {other}"
        ))),
    }
}

fn parse_image_detail(value: &str) -> Result<rig_core::message::ImageDetail> {
    use rig_core::message::ImageDetail;
    match value.trim().to_ascii_lowercase().as_str() {
        "low" => Ok(ImageDetail::Low),
        "high" => Ok(ImageDetail::High),
        "auto" => Ok(ImageDetail::Auto),
        other => Err(Error::Invalid(format!("unsupported image detail: {other}"))),
    }
}

fn is_multimodal_part_array(parts: &[serde_json::Value]) -> bool {
    !parts.is_empty()
        && (parts.iter().all(|part| {
            matches!(
                part.get("type").and_then(|v| v.as_str()),
                Some("text" | "image")
            )
        }) || parts
            .iter()
            .any(|part| part.get("type").and_then(|v| v.as_str()) == Some("image")))
}

/// Whether a run could read this as something that a person said earlier.
pub(crate) fn is_readable_input(value: &serde_json::Value) -> bool {
    user_message_from_value(value).is_ok()
}

fn user_message_from_value(value: &serde_json::Value) -> Result<Message> {
    use rig_core::message::{DocumentSourceKind, Image, UserContent};
    match value {
        serde_json::Value::String(text) => Ok(Message::user(text.clone())),
        serde_json::Value::Array(parts) if is_multimodal_part_array(parts) => {
            let mut content = Vec::with_capacity(parts.len());
            for part in parts {
                let object = part.as_object().ok_or_else(|| {
                    Error::Invalid("multimodal user content part must be an object".into())
                })?;
                match object.get("type").and_then(|v| v.as_str()) {
                    Some("text") => {
                        let text =
                            object.get("text").and_then(|v| v.as_str()).ok_or_else(|| {
                                Error::Invalid(
                                    "text content part must include a string text field".into(),
                                )
                            })?;
                        content.push(UserContent::text(text));
                    }
                    Some("image") => {
                        let mut media_type = object
                            .get("media_type")
                            .or_else(|| object.get("mime_type"))
                            .map(|v| {
                                v.as_str()
                                    .ok_or_else(|| {
                                        Error::Invalid("image media_type must be a string".into())
                                    })
                                    .and_then(parse_image_media_type)
                            })
                            .transpose()?;
                        let detail = object
                            .get("detail")
                            .map(|v| {
                                v.as_str()
                                    .ok_or_else(|| {
                                        Error::Invalid("image detail must be a string".into())
                                    })
                                    .and_then(parse_image_detail)
                            })
                            .transpose()?;
                        let data = if let Some(raw_data) = object
                            .get("data")
                            .or_else(|| object.get("base64"))
                            .and_then(|v| v.as_str())
                            .filter(|s| !s.is_empty())
                        {
                            if let Some(rest) = raw_data.strip_prefix("data:")
                                && let Some((mime, encoded)) = rest.split_once(";base64,")
                                && !encoded.is_empty()
                            {
                                if media_type.is_none() && !mime.is_empty() {
                                    media_type = Some(parse_image_media_type(mime)?);
                                }
                                DocumentSourceKind::Base64(encoded.to_owned())
                            } else {
                                DocumentSourceKind::Base64(raw_data.to_owned())
                            }
                        } else if let Some(url) = object
                            .get("url")
                            .and_then(|v| v.as_str())
                            .filter(|s| !s.is_empty())
                        {
                            DocumentSourceKind::Url(url.to_owned())
                        } else if let Some(file_id) = object
                            .get("file_id")
                            .and_then(|v| v.as_str())
                            .filter(|s| !s.is_empty())
                        {
                            DocumentSourceKind::FileId(file_id.to_owned())
                        } else {
                            return Err(Error::Invalid(
                                "image content part requires non-empty data, url, or file_id"
                                    .into(),
                            ));
                        };
                        content.push(UserContent::Image(Image {
                            data,
                            media_type,
                            detail,
                            native: None,
                        }));
                    }
                    Some(other) => {
                        return Err(Error::Invalid(format!(
                            "unsupported user content part type: {other}"
                        )));
                    }
                    None => {
                        return Err(Error::Invalid(
                            "multimodal user content part is missing type".into(),
                        ));
                    }
                }
            }
            Ok(Message::User { content })
        }
        other => Ok(Message::user(serde_json::to_string(other)?)),
    }
}

struct AgentScopeDropGuard<'a> {
    runtime: &'a crate::Runtime,
    model_key: String,
    owned_attempt: &'a std::sync::Mutex<Option<String>>,
    completed: bool,
}

impl Drop for AgentScopeDropGuard<'_> {
    fn drop(&mut self) {
        if !self.completed && self.owned_attempt.lock().unwrap().take().is_some() {
            self.runtime.cancel_tool(&self.model_key);
            self.runtime.finish_tool(&self.model_key);
        }
    }
}

pub(crate) struct RestoredAgentTools {
    pub(crate) agent: AgentDefinition,
    pub(crate) tools: Vec<crate::registry::Tool>,
    delegates: Vec<crate::delegation::DelegateBinding>,
}

struct VerifiedAgentScope {
    /// What the run was started with, which never changes.
    request: crate::StartRun,
    agent_id: String,
    agent_version: String,
    agent: AgentDefinition,
    scope_tools: Vec<crate::registry::Tool>,
    scope_delegates: Vec<crate::delegation::DelegateBinding>,
    has_final_output: bool,
    has_output_step: bool,
    has_llm_response: bool,
    has_tool_result: bool,
}

fn apply_llm_response_projection(
    turn: &mut ModelTurn,
    projected: &crate::processors::OutputStepResponse,
    processed: serde_json::Value,
) -> Result<()> {
    let updated: crate::processors::OutputStepResponse = serde_json::from_value(processed)
        .map_err(|_| Error::Invalid("invalid llm_response processor output projection".into()))?;
    if updated.tool_calls.len() != projected.tool_calls.len()
        || updated
            .tool_calls
            .iter()
            .zip(&projected.tool_calls)
            .any(|(after, before)| after.id != before.id || after.name != before.name)
    {
        return Err(Error::Invalid(
            "llm_response processor cannot add, remove, or rename tool calls".into(),
        ));
    }
    if updated.text != projected.text {
        let mut replaced = false;
        turn.choice.retain_mut(|item| match item {
            rig_core::message::AssistantContent::Text(part) => {
                if !replaced {
                    part.text = updated.text.clone();
                    replaced = true;
                    !part.text.is_empty()
                } else {
                    false
                }
            }
            _ => true,
        });
        if !replaced && !updated.text.is_empty() {
            turn.choice
                .insert(0, rig_core::message::AssistantContent::text(updated.text));
        }
    }
    Ok(())
}

impl crate::Runtime {
    pub(crate) fn agent_definition_snapshot_version(
        &self,
        id: &str,
        version: &str,
    ) -> Result<serde_json::Value> {
        self.inner
            .registry
            .agent_definition_snapshot_version(id, version)
    }

    pub(crate) async fn init_agent_scope(
        &self,
        db: &mut sqlx::SqliteConnection,
        run: &crate::Run,
        node: &crate::NodeInstance,
        agent_id: &str,
        version: &str,
        input: &serde_json::Value,
    ) -> Result<()> {
        use sqlx::Row;
        if let Some(existing) = sqlx::query(
            "SELECT run_id,agent_id,agent_version FROM agent_snapshots WHERE node_instance_id=?",
        )
        .bind(&node.id)
        .fetch_optional(&mut *db)
        .await?
        {
            if existing.get::<String, _>(0) != run.id
                || existing.get::<String, _>(1) != agent_id
                || existing.get::<String, _>(2) != version
            {
                return Err(Error::Conflict(
                    "agent node definition or run mismatch".into(),
                ));
            }
            return Ok(());
        }
        let reference = crate::DefinitionRef {
            kind: crate::DefinitionKind::Agent,
            id: agent_id.to_owned(),
            version: version.to_owned(),
        };
        let agent = self.resolve_agent_definition_in_tx(db, &reference).await?;
        let has_final_output = self.inner.registry.processors.has_stage(
            &agent.output_processors,
            crate::processors::ProcessorStage::Output,
        )?;
        let has_output_step = self.inner.registry.processors.has_stage(
            &agent.output_processors,
            crate::processors::ProcessorStage::OutputStep,
        )?;
        if has_final_output && agent.ruza_max_output_retries > 0 {
            return Err(Error::Invalid(
                "output processor does not support automatic structured retry".into(),
            ));
        }
        let history = sqlx::query("SELECT history FROM run_contexts WHERE run_id=?")
            .bind(&run.id)
            .fetch_one(&mut *db)
            .await?;
        let stored: Vec<crate::Message> = crate::runtime::decode(history.get(0))?;
        let mut history = Vec::new();
        for message in stored {
            match message.role.as_str() {
                "user" => history.push(user_message_from_value(&message.content)?),
                "background_result" => {
                    let task_id = background::task_for_run(db, &message.run_id)
                        .await?
                        .ok_or_else(|| {
                            Error::Conflict("background message has no durable origin".into())
                        })?;
                    history.push(background::result_message(&task_id, &message.content)?);
                }
                crate::memory::compaction::SUMMARY_ROLE => {
                    history.extend(crate::memory::compaction::summary_messages(&message));
                }
                role @ ("assistant" | activity::TOOL_ACTIVITY_ROLE) => {
                    if role == activity::TOOL_ACTIVITY_ROLE
                        && !(agent.tools.is_empty() && agent.delegates.is_empty())
                        && let Some(calls) = activity::call_messages(db, &message).await?
                    {
                        history.extend(calls);
                        continue;
                    }
                    let text = match message.content {
                        serde_json::Value::String(text) => text,
                        value => value.to_string(),
                    };
                    history.push(Message::assistant(text));
                }
                _ => {}
            }
        }
        let context_row = sqlx::query(
            "SELECT memory_snapshot,retrieval_snapshot FROM run_contexts WHERE run_id=?",
        )
        .bind(&run.id)
        .fetch_one(&mut *db)
        .await?;
        let memory: Option<String> = context_row.get(0);
        let retrieval: Option<String> = context_row.get(1);
        context_documents(memory.as_deref(), retrieval.as_deref())?;
        let input = if agent.input_processors.is_empty() {
            input.clone()
        } else {
            let request = sqlx::query("SELECT request FROM runs WHERE id=?")
                .bind(&run.id)
                .fetch_one(&mut *db)
                .await?;
            let request: crate::StartRun = crate::runtime::decode(request.get(0))?;
            let context = crate::processors::ProcessorContext {
                run_id: run.id.clone(),
                node_instance_id: node.id.clone(),
                stage: crate::processors::ProcessorStage::Input,
                request_context: request.request_context,
            };
            let processors = &self.inner.registry.processors;
            let processed = processors.process(&context, &agent.input_processors, input.clone());
            let undecided = processors.has_stage(
                &agent.input_processors,
                crate::processors::ProcessorStage::InputReview,
            )?;
            if undecided || matches!(processed, Err(Error::ProcessorAbort { .. })) {
                input_review::withhold_input(&mut *db, run, &node.id).await?;
            }
            processed?
        };
        let background_task = if self
            .inner
            .has_background
            .load(std::sync::atomic::Ordering::Acquire)
        {
            background::task_for_run(db, &run.id).await?
        } else {
            None
        };
        let prompt = if let Some(task_id) = background_task {
            background::result_message(&task_id, &input)?
        } else {
            user_message_from_value(&input)?
        };
        let mut state =
            AgentCheckpoint::from(agent.start(prompt, has_final_output).with_history(history));
        if has_output_step {
            state.guardrail = Some(GuardrailState::default());
        }
        if self.inner.registry.processors.has_stage(
            &agent.input_processors,
            crate::processors::ProcessorStage::InputReview,
        )? {
            state.unreviewed_input = Some(input);
        }
        sqlx::query("INSERT INTO agent_snapshots (node_instance_id,run_id,agent_id,agent_version,rig_version,snapshot,turn) VALUES (?,?,?,?,?,?,0)")
            .bind(&node.id).bind(&run.id).bind(agent_id).bind(version).bind(RIG_VERSION).bind(store_agent_state(&mut *db, &node.id, &state).await?)
            .execute(&mut *db).await?;
        Ok(())
    }

    pub(crate) async fn drive_agent(&self, run_id: &crate::RunId) -> Result<()> {
        let node_id: String = sqlx::query_scalar(
            "SELECT node_instance_id FROM agent_snapshots WHERE run_id=? LIMIT 1",
        )
        .bind(run_id)
        .fetch_one(&self.inner.pool)
        .await?;
        self.drive_agent_scope(run_id, &node_id).await
    }

    pub(crate) async fn drive_agent_scope(
        &self,
        run_id: &crate::RunId,
        node_id: &str,
    ) -> Result<()> {
        let owned_attempt = std::sync::Mutex::new(None::<String>);
        let mut drop_guard = AgentScopeDropGuard {
            runtime: self,
            model_key: format!("model:{node_id}"),
            owned_attempt: &owned_attempt,
            completed: false,
        };
        let result = self
            .drive_agent_scope_inner(run_id, node_id, &owned_attempt)
            .await;
        drop_guard.completed = true;
        if let Err(error) = &result {
            let _guard = self.inner.gate.lock().await;
            let mut run = self.get_run(run_id).await?;
            let mut tx = self.begin_write().await?;
            let owned = owned_attempt.lock().unwrap().clone();
            let mut removed_owned = false;
            if let Some(attempt) = &owned {
                let message: Option<String> = sqlx::query_scalar("DELETE FROM agent_attempts WHERE node_instance_id=? AND run_id=? AND attempt_id=? RETURNING message_id")
                    .bind(node_id).bind(run_id).bind(attempt).fetch_optional(&mut *tx).await?;
                if let Some(message_id) = message {
                    Self::record_model_error_in_tx(
                        &mut tx,
                        &mut run,
                        node_id,
                        attempt,
                        &message_id,
                        error,
                    )
                    .await?;
                    removed_owned = true;
                }
            }
            Self::reconcile_agent_scope(&mut tx, run_id, node_id).await?;
            Self::reconcile_stop(&mut tx, &mut run).await?;
            #[cfg(feature = "test-hooks")]
            if removed_owned {
                crate::runtime::test_model_error_barrier("before").await?;
            }
            tx.commit().await?;
            *owned_attempt.lock().unwrap() = None;
            if removed_owned {
                self.finish_tool(&format!("model:{node_id}"));
                #[cfg(feature = "test-hooks")]
                crate::runtime::test_model_error_barrier("after").await?;
            }
            self.wake();
        }
        result
    }

    /// Restore the same authorized tool scope for dispatch and for manual script reconciliation.
    pub(crate) async fn restore_agent_tools(
        &self,
        run: &crate::Run,
        reference: &crate::DefinitionRef,
        selection: Option<&str>,
    ) -> Result<RestoredAgentTools> {
        use crate::runtime::decode;
        use sqlx::Row;
        let mut agent = self.resolve_agent_definition(reference).await?;
        let bindings = self.resolve_agent_bindings(reference).await?;
        let resolved_snapshot = self.resolve_agent_snapshot(reference).await?;
        let definition = sqlx::query("SELECT data FROM definitions WHERE run_id=?")
            .bind(&run.id)
            .fetch_one(&self.inner.pool)
            .await?;
        let definition: serde_json::Value = decode(definition.get(0))?;
        let snapshot = if run.target.kind == crate::TargetKind::Agent {
            &definition
        } else {
            let key = serde_json::to_string(reference)?;
            definition
                .get("dependencies")
                .and_then(|v| v.get(&key))
                .ok_or_else(|| Error::Conflict("missing agent definition snapshot".into()))?
        };
        if crate::runtime::normalize_definition_snapshot(snapshot.clone())?
            != crate::runtime::normalize_definition_snapshot(resolved_snapshot)?
        {
            return Err(Error::Conflict(
                "agent definition does not match run snapshot".into(),
            ));
        }
        let stored_tools: Vec<serde_json::Value> = serde_json::from_value(
            snapshot
                .get("tools")
                .cloned()
                .ok_or_else(|| Error::Conflict("missing tool definition snapshot".into()))?,
        )?;
        if stored_tools.len() != bindings.len() {
            return Err(Error::Conflict(
                "agent tool binding does not match snapshot".into(),
            ));
        }
        let mut scope_tools = stored_tools
            .into_iter()
            .map(|stored| {
                let expected: crate::ToolDefinition = serde_json::from_value(stored.clone())?;
                if bindings.get(&expected.id) != Some(&expected.version) {
                    return Err(Error::Conflict(
                        "agent tool version does not match snapshot".into(),
                    ));
                }
                let tool = self
                    .inner
                    .registry
                    .tool_version(&expected.id, &expected.version)
                    .ok_or_else(|| Error::Conflict("tool definition version not found".into()))?;
                if crate::runtime::normalize_definition_snapshot(tool.snapshot()?)?
                    != crate::runtime::normalize_definition_snapshot(stored)?
                {
                    return Err(Error::Conflict(
                        "tool definition does not match snapshot".into(),
                    ));
                }
                Ok(tool.clone())
            })
            .collect::<Result<Vec<_>>>()?;
        if run.target.kind == crate::TargetKind::Agent
            && let Some(frozen) = selection
        {
            let frozen: selection::FrozenAgentSelection = decode(frozen)?;
            if let Some(model) = self.inner.registry.restore_selected_model(&frozen)? {
                agent.model = model;
            }
            if let Some(selected) = frozen.tools {
                scope_tools.retain(|tool| selected.contains(&tool.definition.id));
                agent.tools = selected;
            }
        }
        let delegates = serde_json::from_value(
            snapshot
                .get("delegates")
                .cloned()
                .unwrap_or_else(|| serde_json::json!([])),
        )?;
        Ok(RestoredAgentTools {
            agent,
            tools: scope_tools,
            delegates,
        })
    }

    async fn drive_agent_scope_inner(
        &self,
        run_id: &crate::RunId,
        node_id: &str,
        owned_attempt: &std::sync::Mutex<Option<String>>,
    ) -> Result<()> {
        use crate::{
            Approval, ApprovalStatus, Message as StoredMessage, RunStatus,
            runtime::{IdKind, decode, encode, now, typed_id},
        };
        use rig_agent::run::{AgentRunStep, PendingToolCall};
        use rig_core::{
            message::ToolName,
            tool::{ToolOutput, ToolResult},
        };
        use serde_json::json;
        use sqlx::Row;
        let mut guard = self.inner.gate.lock().await;
        let mut verified: Option<VerifiedAgentScope> = None;
        let mut committed = CommittedState::default();
        let mut message_sizes = crate::context::MessageSizes::default();
        loop {
            let (mut run, stopping) = self.get_run_and_stop(run_id).await?;
            if self.inner.shutdown.is_cancelled()
                || stopping
                || run.status == RunStatus::OutcomeUnknown
                || !matches!(
                    run.status,
                    RunStatus::Waiting | RunStatus::Running | RunStatus::Suspended
                )
            {
                let mut tx = self.begin_write().await?;
                // A stop may arrive after the candidate is saved; release this driver's review claim so draining does not wait on orphaned work.
                let owned = owned_attempt.lock().unwrap().take();
                if let Some(attempt) = owned {
                    let removed = sqlx::query("DELETE FROM agent_attempts WHERE node_instance_id=? AND run_id=? AND attempt_id=?")
                        .bind(node_id).bind(run_id).bind(attempt).execute(&mut *tx).await?;
                    if removed.rows_affected() == 1 {
                        self.finish_tool(&format!("model:{node_id}"));
                    }
                }
                Self::reconcile_agent_scope(&mut tx, run_id, node_id).await?;
                if matches!(
                    run.status,
                    RunStatus::Success | RunStatus::Failed | RunStatus::Canceled
                ) {
                    let terminal = if run.status == RunStatus::Failed {
                        crate::NodeStatus::Failed
                    } else {
                        crate::NodeStatus::Canceled
                    };
                    sqlx::query("UPDATE node_instances SET status=?,revision=revision+1,updated_at=? WHERE id=? AND status=?")
                        .bind(encode(&terminal)?).bind(now()).bind(node_id).bind(encode(&crate::NodeStatus::Pending)?).execute(&mut *tx).await?;
                } else {
                    Self::reconcile_stop(&mut tx, &mut run).await?;
                }
                tx.commit().await?;
                self.wake();
                return Ok(());
            }
            if verified.is_none() {
                self.check_definition(&run).await?;
            }
            let row = sqlx::query("SELECT rig_version,snapshot,turn,agent_id,agent_version FROM agent_snapshots WHERE node_instance_id=? AND run_id=?")
                .bind(node_id).bind(run_id).fetch_one(&self.inner.pool).await?;
            let context_row = sqlx::query(
                "SELECT memory_snapshot,retrieval_snapshot,agent_selection FROM run_contexts WHERE run_id=?",
            )
            .bind(run_id)
            .fetch_one(&self.inner.pool)
            .await?;
            let memory: Option<String> = context_row.get(0);
            let retrieval: Option<String> = context_row.get(1);
            let documents = context_documents(memory.as_deref(), retrieval.as_deref())?;
            let agent_id: String = row.get(3);
            let agent_version: String = row.get(4);
            if verified.is_none() {
                let reference = crate::DefinitionRef {
                    kind: crate::DefinitionKind::Agent,
                    id: agent_id.clone(),
                    version: agent_version.clone(),
                };
                let RestoredAgentTools {
                    mut agent,
                    tools: scope_tools,
                    delegates: mut scope_delegates,
                } = self
                    .restore_agent_tools(&run, &reference, context_row.get(2))
                    .await?;
                if self
                    .inner
                    .has_background
                    .load(std::sync::atomic::Ordering::Acquire)
                    && background::has_results(&self.inner.pool, run_id).await?
                {
                    agent.instructions.push_str(background::RESULT_INSTRUCTIONS);
                }
                let inbound: i64 =
                    sqlx::query_scalar("SELECT COUNT(*) FROM inbound_invocations WHERE run_id=?")
                        .bind(run_id)
                        .fetch_one(&self.inner.pool)
                        .await?;
                if inbound != 0 {
                    scope_delegates.clear();
                }
                let processors = &self.inner.registry.processors;
                let has_final_output = processors.has_stage(
                    &agent.output_processors,
                    crate::processors::ProcessorStage::Output,
                )?;
                let has_output_step = processors.has_stage(
                    &agent.output_processors,
                    crate::processors::ProcessorStage::OutputStep,
                )?;
                let has_llm_response = processors.has_stage(
                    &agent.llm_response_processors,
                    crate::processors::ProcessorStage::LlmResponse,
                )? || processors.has_stage(
                    &agent.output_processors,
                    crate::processors::ProcessorStage::LlmResponse,
                )?;
                let has_tool_result = processors.has_stage(
                    &agent.tool_result_processors,
                    crate::processors::ProcessorStage::ToolResult,
                )?;
                let request: String = sqlx::query_scalar("SELECT request FROM runs WHERE id=?")
                    .bind(run_id)
                    .fetch_one(&self.inner.pool)
                    .await?;
                verified = Some(VerifiedAgentScope {
                    request: decode(&request)?,
                    agent_id: agent_id.clone(),
                    agent_version: agent_version.clone(),
                    agent,
                    scope_tools,
                    scope_delegates,
                    has_final_output,
                    has_output_step,
                    has_llm_response,
                    has_tool_result,
                });
            }
            let verified_scope = verified.as_ref().expect("verified scope initialized");
            if agent_id != verified_scope.agent_id || agent_version != verified_scope.agent_version
            {
                return Err(Error::Conflict(
                    "agent node definition or run mismatch".into(),
                ));
            }
            let agent = &verified_scope.agent;
            let scope_tools = &verified_scope.scope_tools;
            let scope_delegates = &verified_scope.scope_delegates;
            let has_final_output = verified_scope.has_final_output;
            let has_output_step = verified_scope.has_output_step;
            let has_llm_response = verified_scope.has_llm_response;
            let has_tool_result = verified_scope.has_tool_result;
            if !reads_checkpoints_of(row.get(0)) {
                return Err(Error::Conflict("incompatible Rig snapshot version".into()));
            }
            let mut state = committed
                .take(&mut *self.inner.pool.acquire().await?, node_id, row.get(1))
                .await?;
            if has_output_step != state.guardrail.is_some() {
                return Err(Error::Conflict(
                    "agent review definition does not match checkpoint".into(),
                ));
            }
            if let Some(review) = &state.guardrail {
                match &review.phase {
                    ReviewPhase::Terminated(termination) => return Err(termination.error()),
                    ReviewPhase::Reviewing(_) => {
                        drop(guard);
                        if !self
                            .review_agent_candidate(run_id, node_id, agent, owned_attempt)
                            .await?
                        {
                            return Ok(());
                        }
                        guard = self.inner.gate.lock().await;
                        continue;
                    }
                    ReviewPhase::Ready => {}
                    ReviewPhase::Stopped => {
                        return Err(Error::Conflict(
                            "candidate stopped without stop intent".into(),
                        ));
                    }
                }
            }
            if let Some(input) = state.unreviewed_input.take() {
                // Other services answer in their own time, so the review must not hold up other runs.
                drop(guard);
                if !self
                    .review_agent_input(run_id, node_id, agent, input)
                    .await?
                {
                    return Ok(());
                }
                self.accept_agent_input(run_id, node_id, row.get(1), &state)
                    .await?;
                guard = self.inner.gate.lock().await;
                continue;
            }
            let saved_turn: i64 = row.get(2);
            committed.keep(row.get(1), state.clone());
            let step = state
                .next_step()
                .map_err(|e| Error::Internal(e.to_string()))?;
            match step {
                AgentRunStep::CallModel {
                    prompt,
                    history,
                    turn,
                } => {
                    use crate::processors::{ProcessorContext, ProcessorStage};
                    let processors = &self.inner.registry.processors;
                    let has_input_step =
                        processors.has_stage(&agent.input_processors, ProcessorStage::InputStep)?;
                    let has_llm_request = processors
                        .has_stage(&agent.input_processors, ProcessorStage::LlmRequest)?;
                    let mut fresh_effective = false;
                    if has_input_step
                        || has_llm_request
                        || has_output_step
                        || agent.context_budget.is_some()
                    {
                        let request = &verified_scope.request;
                        let mut context = ProcessorContext {
                            run_id: run_id.to_owned(),
                            node_instance_id: node_id.to_owned(),
                            stage: ProcessorStage::InputStep,
                            request_context: request.request_context.clone(),
                        };
                        if state.step.as_ref().is_none_or(|step| step.turn != turn) {
                            let raw_messages = history
                                .iter()
                                .cloned()
                                .chain([prompt.clone()])
                                .collect::<Vec<_>>();
                            let rig_message_count = raw_messages.len();
                            let input = if let Some(previous) = &state.step {
                                if previous.rig_message_count > rig_message_count {
                                    return Err(Error::Conflict(
                                        "agent message progress does not match checkpoint".into(),
                                    ));
                                }
                                let mut input = previous.input.clone();
                                input.messages.extend(
                                    raw_messages.into_iter().skip(previous.rig_message_count),
                                );
                                input
                            } else {
                                EffectiveAgentRequest {
                                    instructions: agent.instructions.clone(),
                                    messages: raw_messages,
                                }
                            };
                            let input = if has_input_step {
                                let projected = processors.process_request_bounded(
                                    &context,
                                    &agent.input_processors,
                                    input.project(),
                                    1024 * 1024,
                                )?;
                                input.merge(projected)?
                            } else {
                                input
                            };
                            state.step = Some(AgentStepCheckpoint {
                                turn,
                                rig_message_count,
                                input,
                                effective: None,
                            });
                            // Commit InputStep first; later phase failures or restarts must not
                            // rerun committed phases. Without such a processor there is nothing to
                            // protect, and the attempt below stores the step.
                            if has_input_step {
                                let mut tx = self.begin_write().await?;
                                sqlx::query("UPDATE agent_snapshots SET snapshot=? WHERE node_instance_id=? AND run_id=?")
                                    .bind(committed.store(&mut tx, node_id, &state).await?).bind(node_id).bind(run_id)
                                    .execute(&mut *tx).await?;
                                tx.commit().await?;
                            }
                        }
                        let step = state.step.as_mut().ok_or_else(|| {
                            Error::Conflict("agent phase checkpoint is missing".into())
                        })?;
                        if step.effective.is_none() {
                            let effective = if has_llm_request {
                                context.stage = ProcessorStage::LlmRequest;
                                let projected = processors.process_request_bounded(
                                    &context,
                                    &agent.input_processors,
                                    step.input.project(),
                                    1024 * 1024,
                                )?;
                                step.input.merge(projected)?
                            } else {
                                step.input.clone()
                            };
                            step.effective = Some(effective);
                            fresh_effective = true;
                        }
                    }
                    let request_number = guardrail::request_number(&state, turn)?;
                    if has_output_step && request_number > agent.max_steps {
                        return Err(Error::Invalid("model request count exceeded limit".into()));
                    }
                    let effective = state
                        .step
                        .as_ref()
                        .filter(|step| step.turn == turn)
                        .and_then(|step| step.effective.clone());
                    let mut has_strict_tools = false;
                    let mut defs = agent
                        .tools
                        .iter()
                        .map(|name| {
                            let tool = scope_tools
                                .iter()
                                .find(|tool| &tool.definition.id == name)
                                .ok_or_else(|| Error::Conflict("tool not in snapshot".into()))?;
                            has_strict_tools |= tool.definition.strict;
                            let name = ToolName::new(name.clone())
                                .map_err(|e| Error::Invalid(e.to_string()))?;
                            let description = tool.display_description().to_owned();
                            #[cfg(feature = "code-mode")]
                            let description = if tool.execution == crate::registry::ToolExecution::CodeMode {
                                let resumable = tool.code_mode_backend.as_ref().is_some_and(|backend| backend.supports_resumable_writes());
                                let eligible_tools: Vec<&crate::registry::Tool> = scope_tools
                                    .iter()
                                    .filter(|candidate| {
                                        candidate.eligible_for_script(resumable)
                                            && agent.tools.contains(&candidate.definition.id)
                                    })
                                    .collect();
                                let available = eligible_tools
                                    .iter()
                                    .map(|candidate| json!({
                                        "name": candidate.definition.id,
                                        "description": candidate.definition.description,
                                        "input_schema": candidate.definition.input_schema,
                                        "output_schema": candidate.definition.output_schema,
                                        "require_approval": candidate.definition.require_approval,
                                    }))
                                    .collect::<Vec<_>>();
                                let declarations =
                                    crate::code_mode::typescript::generate_tool_declarations(&eligible_tools);
                                format!("{description} Only these tools are available through await tools.call(name, args) or await tools.<name>(args): {}. TypeScript declarations:\n```ts\n{declarations}\n```\nJavaScript and TypeScript type annotations are accepted. Use Promise.all([...]) or await tools.all([...]) to fan out independent read-only calls concurrently. Return the final JSON result with return. When the list includes an approval-gated tool, use deterministic code; ambient clocks and randomness are unavailable.", serde_json::to_string(&available)?)
                            } else {
                                description
                            };
                            Ok(Arc::new(ToolDefinition::new(
                                name,
                                description,
                                crate::schema::for_model(&tool.definition.input_schema),
                            )))
                        })
                        .collect::<Result<Vec<_>>>()?;
                    // Tool search: advertise the always-on tools, the search tool, and whatever
                    // earlier searches in this run returned.
                    if let Some(search) = &agent.tool_search {
                        let loaded = crate::tool_search::loaded_tools(state.messages());
                        defs.retain(|def| {
                            let name = def.name.as_str();
                            name == crate::tool_search::SEARCH_TOOL
                                || search.always.iter().any(|always| always == name)
                                || loaded.contains(name)
                        });
                    }
                    for binding in scope_delegates {
                        defs.push(Arc::new(ToolDefinition::new(
                            ToolName::new(format!("delegate_{}", binding.alias))
                                .map_err(|e| Error::Invalid(e.to_string()))?,
                            match agent.delegate_descriptions.get(&binding.alias) {
                                Some(description) => description.clone(),
                                None => format!("delegate task to {}", binding.alias),
                            },
                            delegate_parameters(),
                        )));
                    }
                    state.advertise_tools(turn, defs.clone());
                    // Fit the request into the token budget once, when its effective form is first
                    // built; the result is persisted with the attempt so recovery sends the same request.
                    let mut context_report = None;
                    let mut summary_job = None;
                    if fresh_effective && let Some(budget) = agent.context_budget {
                        let reported = state
                            .completion_calls()
                            .last()
                            .and_then(|call| call.usage.input_tokens);
                        let history_len = state.input_chat_history().len();
                        let mut context = state.context.take().unwrap_or_default();
                        self.collect_step_summary(run_id, node_id, &mut context.summaries)
                            .await?;
                        let summarizer = self
                            .inner
                            .registry
                            .conversation_compaction()
                            .filter(|config| config.summarize_runs);
                        let summary_input = summarizer.map(|config| config.max_input_tokens);
                        let step = state
                            .step
                            .as_mut()
                            .filter(|step| step.turn == turn)
                            .ok_or_else(|| {
                                Error::Conflict("agent phase checkpoint is missing".into())
                            })?;
                        let effective = step.effective.as_mut().ok_or_else(|| {
                            Error::Conflict("effective model request is missing".into())
                        })?;
                        let mut instructions = effective.instructions.clone();
                        let mut messages = effective.messages.clone();
                        let fixed = crate::context::FixedParts {
                            tools: defs
                                .iter()
                                .map(|def| serde_json::to_string(&**def))
                                .collect::<serde_json::Result<_>>()?,
                            documents: documents
                                .iter()
                                .map(|document| document.text.clone())
                                .collect(),
                        };
                        let mut sizes = std::mem::take(&mut message_sizes);
                        let (instructions, messages, context, sizes, report, job) =
                            tokio::task::spawn_blocking(move || {
                                let untrimmed = summary_input.map(|_| messages.clone());
                                let report = crate::context::fit_step(
                                    &mut instructions,
                                    &mut messages,
                                    history_len,
                                    &fixed,
                                    &budget,
                                    &mut context,
                                    &mut sizes,
                                    reported,
                                );
                                let job = match (&report, summary_input, untrimmed) {
                                    (Ok(report), Some(max_input_tokens), Some(untrimmed)) => {
                                        step_summary::plan(
                                            &untrimmed,
                                            history_len,
                                            report.untrimmed_tokens,
                                            &budget,
                                            max_input_tokens,
                                            &mut context.summaries,
                                        )
                                    }
                                    _ => None,
                                };
                                (instructions, messages, context, sizes, report, job)
                            })
                            .await
                            .map_err(|_| Error::Internal("context fitting task failed".into()))?;
                        message_sizes = sizes;
                        let report = report?;
                        effective.instructions = instructions;
                        effective.messages = messages;
                        summary_job = summarizer
                            .zip(job)
                            .map(|(config, job)| (config, context.summaries.failures, job));
                        state.context = Some(context);
                        context_report = Some(report);
                    }
                    let effective = if context_report.is_some() {
                        state
                            .step
                            .as_ref()
                            .filter(|step| step.turn == turn)
                            .and_then(|step| step.effective.clone())
                    } else {
                        effective
                    };
                    let attempt_id = typed_id(IdKind::Attempt);
                    let message_id = typed_id(IdKind::Message);
                    let mut tx = self.begin_write().await?;
                    let inserted = sqlx::query("INSERT OR IGNORE INTO agent_attempts (node_instance_id,run_id,attempt_id,message_id) VALUES (?,?,?,?)")
                        .bind(node_id).bind(run_id)
                        .bind(&attempt_id).bind(&message_id)
                        .execute(&mut *tx)
                        .await?;
                    if inserted.rows_affected() == 0 {
                        return Ok(());
                    }
                    self.reserve_budget_in_tx(&mut tx, &run.id, 1, 0, 0, Some(0))
                        .await?;
                    *owned_attempt.lock().unwrap() = Some(attempt_id.clone());
                    sqlx::query(
                        "UPDATE agent_snapshots SET snapshot=?,turn=? WHERE node_instance_id=?",
                    )
                    .bind(committed.store(&mut tx, node_id, &state).await?)
                    .bind(turn as i64)
                    .bind(node_id)
                    .execute(&mut *tx)
                    .await?;
                    sqlx::query("UPDATE node_instances SET status=?,revision=revision+1,updated_at=? WHERE id=?").bind(encode(&crate::NodeStatus::Running)?).bind(now()).bind(node_id).execute(&mut *tx).await?;
                    run.status = RunStatus::Running;
                    let mut step_payload = json!({"turn":turn,"attempt_id":attempt_id,"node_instance_id":node_id,"model":agent.model.label()});
                    if let Some(report) = &context_report {
                        step_payload["context"] = serde_json::to_value(report)?;
                    }
                    Self::save(&mut tx, &mut run, crate::EventKind::StepStart, step_payload)
                        .await?;
                    tx.commit().await?;
                    self.wake_run(&run);
                    let model_key = format!("model:{node_id}");
                    let model_context = self.begin_model(&model_key);
                    drop(guard);
                    if let Some((config, failures, job)) = summary_job {
                        self.start_step_summary(run_id, node_id, failures, config, job)
                            .await;
                    }
                    let model_wait = wait_model(
                        &self.inner.shutdown,
                        std::time::Duration::from_millis(agent.model_settings.timeout.step_ms),
                        agent.stream_model(
                            prompt,
                            history,
                            defs,
                            request_number,
                            effective,
                            StreamSink {
                                runtime: self,
                                run_id,
                                node_id,
                                attempt_id: &attempt_id,
                                message_id: &message_id,
                                documents,
                                has_final_output,
                                has_output_step,
                                has_llm_response,
                                has_strict_tools,
                            },
                        ),
                    );
                    let response = tokio::select! {
                        result = model_wait => Ok(result),
                        _ = model_context.cancelled() => Ok(None),
                        stopped = self.wait_agent_stop(run_id) => stopped.map(|_| None),
                    };
                    guard = self.inner.gate.lock().await;
                    let response = response?;
                    let stopped;
                    (run, stopped) = self.get_run_and_stop(run_id).await?;
                    let attempt = sqlx::query(
                        "SELECT attempt_id FROM agent_attempts WHERE node_instance_id=?",
                    )
                    .bind(node_id)
                    .fetch_optional(&self.inner.pool)
                    .await?;
                    if attempt.as_ref().map(|r| r.get::<String, _>(0)) != Some(attempt_id.clone()) {
                        *owned_attempt.lock().unwrap() = None;
                        return Ok(());
                    }
                    self.finish_tool(&model_key);
                    if response.is_none() || self.inner.shutdown.is_cancelled() || stopped {
                        let mut tx = self.begin_write().await?;
                        sqlx::query(
                            "DELETE FROM agent_attempts WHERE node_instance_id=? AND attempt_id=?",
                        )
                        .bind(node_id)
                        .bind(&attempt_id)
                        .execute(&mut *tx)
                        .await?;
                        Self::reconcile_agent_scope(&mut tx, run_id, node_id).await?;
                        Self::reconcile_stop(&mut tx, &mut run).await?;
                        tx.commit().await?;
                        *owned_attempt.lock().unwrap() = None;
                        self.wake();
                        return Ok(());
                    }
                    if !matches!(
                        run.status,
                        RunStatus::Running | RunStatus::Suspended | RunStatus::OutcomeUnknown
                    ) {
                        let mut tx = self.begin_write().await?;
                        sqlx::query(
                            "DELETE FROM agent_attempts WHERE node_instance_id=? AND attempt_id=?",
                        )
                        .bind(node_id)
                        .bind(&attempt_id)
                        .execute(&mut *tx)
                        .await?;
                        Self::reconcile_agent_scope(&mut tx, run_id, node_id).await?;
                        Self::reconcile_stop(&mut tx, &mut run).await?;
                        tx.commit().await?;
                        *owned_attempt.lock().unwrap() = None;
                        self.wake();
                        return Ok(());
                    }
                    let response = response.expect("shutdown checked");
                    let response = match response {
                        Err(error @ Error::Provider { .. })
                            if processors.has_stage(
                                &agent.output_processors,
                                ProcessorStage::ApiError,
                            )? =>
                        {
                            // Hooks see only the SDK's sanitized error projection; private provider records never cross this boundary.
                            // They run before the terminal error commit and must remain safely repeatable after a crash.
                            let request = &verified_scope.request;
                            let Error::Provider { code, message } = &error else {
                                unreachable!()
                            };
                            let context = ProcessorContext {
                                run_id: run_id.to_owned(),
                                node_instance_id: node_id.to_owned(),
                                stage: ProcessorStage::ApiError,
                                request_context: request.request_context.clone(),
                            };
                            match processors.process_bounded(
                                &context,
                                &agent.output_processors,
                                serde_json::to_value(crate::processors::ApiError {
                                    code: code.clone(),
                                    message: (*message).to_owned(),
                                })?,
                                4096,
                            ) {
                                Ok(_) => Err(error),
                                Err(hook_error) => Err(hook_error),
                            }
                        }
                        other => other,
                    };
                    // Preserve the claim until scope cleanup atomically persists the failure.
                    let ModelReply {
                        turn: mut response,
                        model: answered_by,
                        cached,
                    } = response?;
                    if has_llm_response {
                        let llm_result = async {
                            let request = &verified_scope.request;
                            let context = ProcessorContext {
                                run_id: run_id.to_owned(),
                                node_instance_id: node_id.to_owned(),
                                stage: ProcessorStage::LlmResponse,
                                request_context: request.request_context.clone(),
                            };
                            let projected = guardrail::project(&response)?;
                            let mut value = serde_json::to_value(&projected)?;
                            if !agent.llm_response_processors.is_empty() {
                                value = processors.process_bounded(
                                    &context,
                                    &agent.llm_response_processors,
                                    value,
                                    1024 * 1024,
                                )?;
                            }
                            if !agent.output_processors.is_empty()
                                && processors.has_stage(
                                    &agent.output_processors,
                                    ProcessorStage::LlmResponse,
                                )?
                            {
                                value = processors.process_bounded(
                                    &context,
                                    &agent.output_processors,
                                    value,
                                    1024 * 1024,
                                )?;
                            }
                            apply_llm_response_projection(&mut response, &projected, value)
                        }
                        .await;
                        llm_result?;
                    }
                    if (has_final_output || has_llm_response) && !has_output_step {
                        let text_bytes = response
                            .choice
                            .iter()
                            .try_fold(0usize, |total, content| {
                                let size = match content {
                                    rig_core::message::AssistantContent::Text(text) => {
                                        text.text.len()
                                    }
                                    _ => 0,
                                };
                                total.checked_add(size)
                            })
                            .ok_or_else(|| {
                                Error::Invalid("raw output exceeds size limit".into())
                            })?;
                        if text_bytes > 1024 * 1024 {
                            return Err(Error::Invalid("raw output exceeds size limit".into()));
                        }
                    }
                    if has_output_step {
                        let review = ReviewState {
                            attempt_id: attempt_id.clone(),
                            message_id: message_id.clone(),
                            turn,
                            request_number,
                            candidate: response,
                            model: Some(answered_by),
                            cached,
                            next_processor: 0,
                            revision: 0,
                        };
                        if guardrail::validate_candidate(&review.candidate).is_err() {
                            let error = self
                                .reject_agent_candidate(
                                    &mut run, node_id, agent, &mut state, &review,
                                )
                                .await?;
                            *owned_attempt.lock().unwrap() = None;
                            #[cfg(feature = "test-hooks")]
                            {
                                drop(guard);
                                guardrail::test_barrier("terminated", run_id, node_id).await?;
                            }
                            return Err(error);
                        }
                        state
                            .guardrail
                            .as_mut()
                            .ok_or_else(|| {
                                Error::Conflict("agent review checkpoint is missing".into())
                            })?
                            .phase = ReviewPhase::Reviewing(Box::new(review));
                        let mut tx = self.begin_write().await?;
                        sqlx::query("UPDATE agent_snapshots SET snapshot=? WHERE node_instance_id=? AND run_id=?")
                            .bind(committed.store(&mut tx, node_id, &state).await?).bind(node_id).bind(run_id).execute(&mut *tx).await?;
                        tx.commit().await?;
                        self.wake();
                        #[cfg(feature = "test-hooks")]
                        {
                            drop(guard);
                            guardrail::test_barrier("candidate", run_id, node_id).await?;
                            guard = self.inner.gate.lock().await;
                        }
                        continue;
                    }
                    let deferred_deltas = if has_llm_response && !has_final_output {
                        Some(guardrail::project(&response)?.text)
                    } else {
                        None
                    };
                    let usage = step_usage(&response.usage, cached)?;
                    let finish_reason = public_finish_reason(response.finish_reason.as_ref());
                    let refused_calls = match accept_turn(&mut state, response) {
                        Ok(refused) => refused,
                        Err(error) => {
                            sqlx::query("DELETE FROM agent_attempts WHERE node_instance_id=? AND attempt_id=?")
                                .bind(node_id)
                                .bind(&attempt_id)
                                .execute(&self.inner.pool)
                                .await?;
                            *owned_attempt.lock().unwrap() = None;
                            return Err(error);
                        }
                    };
                    let mut tx = self.begin_write().await?;
                    let stored = committed.store(&mut tx, node_id, &state).await?;
                    sqlx::query("UPDATE agent_snapshots SET snapshot=? WHERE node_instance_id=?")
                        .bind(&stored)
                        .bind(node_id)
                        .execute(&mut *tx)
                        .await?;
                    sqlx::query(
                        "DELETE FROM agent_attempts WHERE node_instance_id=? AND attempt_id=?",
                    )
                    .bind(node_id)
                    .bind(&attempt_id)
                    .execute(&mut *tx)
                    .await?;
                    if let Some(text) = &deferred_deltas {
                        for chunk in guardrail::text_batches(text) {
                            Self::save(
                                &mut tx,
                                &mut run,
                                crate::EventKind::TextDelta,
                                json!({"message_id":message_id,"attempt_id":attempt_id,"text":chunk}),
                            )
                            .await?;
                        }
                    }
                    let reported_tokens = if cached {
                        Some(0)
                    } else {
                        usage["total_tokens"].as_u64()
                    };
                    self.reserve_budget_in_tx(&mut tx, &run.id, 0, 0, 0, reported_tokens)
                        .await?;
                    Self::save(
                        &mut tx,
                        &mut run,
                        crate::EventKind::StepFinish,
                        json!({"turn":turn,"attempt_id":attempt_id,"message_id":message_id,"model":answered_by,"usage":usage,"cached":cached,"finish_reason":finish_reason,"node_instance_id":node_id}),
                    )
                    .await?;
                    for refused in refused_calls {
                        Self::save(
                            &mut tx,
                            &mut run,
                            crate::EventKind::RuzaToolInvalid,
                            refused,
                        )
                        .await?;
                    }
                    tx.commit().await?;
                    committed.keep(stored, state);
                    *owned_attempt.lock().unwrap() = None;
                    self.wake_run(&run);
                }
                AgentRunStep::CallTools { calls } => {
                    if calls.is_empty() {
                        return Err(Error::Internal("Rig returned an empty tool call".into()));
                    }
                    let mut tx = self.begin_write().await?;
                    // Whether none of these calls has been seen before, so that nothing about them
                    // needs to be looked up.
                    let mut all_new = true;
                    let mut seen = std::collections::HashSet::new();
                    for (index, pending) in calls.iter().enumerate() {
                        let wire_id = match pending {
                            PendingToolCall::Execute(c) => c.tool_call().id.to_string(),
                            PendingToolCall::Malformed(c) => c.id().to_string(),
                            _ => return Err(Error::Invalid("unknown tool call type".into())),
                        };
                        if !seen.insert(wire_id.clone()) {
                            return Err(Error::Invalid(
                                "duplicate tool call ID in the same turn".into(),
                            ));
                        }
                        let added = sqlx::query("INSERT INTO agent_call_map (node_instance_id,run_id,turn,call_index,rig_call_id,call_id) VALUES (?,?,?,?,?,?) ON CONFLICT(node_instance_id,turn,rig_call_id) DO NOTHING")
                            .bind(node_id)
                            .bind(run_id)
                            .bind(saved_turn)
                            .bind(index as i64)
                            .bind(&wire_id)
                            .bind(format!("{node_id}:{saved_turn}:{index}"))
                            .execute(&mut *tx)
                            .await?;
                        all_new &= added.rows_affected() == 1;
                    }
                    // Arguments that do not fit go back to the model before anything is recorded,
                    // put up for approval, or run. The rest of the turn follows in the next round.
                    let mut unfit = Vec::new();
                    for pending in &calls {
                        let PendingToolCall::Execute(exec) = pending else {
                            continue;
                        };
                        let call = exec.tool_call();
                        let tool_id = call.function.name.as_str();
                        let input = call.function.arguments_value();
                        let problem = if scope_delegates
                            .iter()
                            .any(|binding| format!("delegate_{}", binding.alias) == tool_id)
                        {
                            delegation::delegate_input_problem(&input)
                        } else if agent.tools.iter().any(|id| id == tool_id) {
                            scope_tools
                                .iter()
                                .find(|tool| tool.definition.id == tool_id)
                                .and_then(|tool| tool.input_problem(&input))
                        } else {
                            None
                        };
                        let Some(problem) = problem else { continue };
                        let recorded: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM calls c JOIN agent_call_map m ON m.call_id=c.id WHERE m.node_instance_id=? AND m.turn=? AND m.rig_call_id=?)")
                            .bind(node_id).bind(saved_turn).bind(call.id.to_string()).fetch_one(&mut *tx).await?;
                        if !recorded {
                            unfit.push((exec.clone(), tool_id.to_owned(), problem));
                        }
                    }
                    if !unfit.is_empty() {
                        for (exec, tool_id, problem) in unfit {
                            let wire_id = exec.tool_call().id.to_string();
                            state
                                .answer(exec.answer(ToolResult::failed(
                                    rig_core::tool::ToolExecutionError::invalid_args(&problem),
                                )))
                                .map_err(|e| Error::Internal(e.to_string()))?;
                            Self::save(
                                &mut tx,
                                &mut run,
                                crate::EventKind::RuzaToolInvalid,
                                json!({"tool_call_id":wire_id,"tool_id":tool_id,"reason":problem}),
                            )
                            .await?;
                        }
                        sqlx::query(
                            "UPDATE agent_snapshots SET snapshot=? WHERE node_instance_id=?",
                        )
                        .bind(committed.store(&mut tx, node_id, &state).await?)
                        .bind(node_id)
                        .execute(&mut *tx)
                        .await?;
                        tx.commit().await?;
                        self.wake();
                        continue;
                    }
                    // Register all approvals for this turn at once, deciding whether runnable work remains before publishing the suspend boundary.
                    let mut requested_approvals = Vec::new();
                    for pending in &calls {
                        let PendingToolCall::Execute(exec) = pending else {
                            continue;
                        };
                        let call = exec.tool_call();
                        let tool_id = call.function.name.as_str();
                        if let Some(binding) = scope_delegates
                            .iter()
                            .find(|b| format!("delegate_{}", b.alias) == tool_id)
                        {
                            all_new = false;
                            let input = call.function.arguments_value();
                            crate::schema::validate(&delegate_input_schema(), &input)?;
                            let task = input["input"].as_str().ok_or_else(|| {
                                Error::Invalid("delegation task must be text".into())
                            })?;
                            if task.len() > delegation::MAX_TASK_BYTES {
                                return Err(Error::Invalid(
                                    "delegation task exceeds 16 KiB".into(),
                                ));
                            }
                            let map = sqlx::query("SELECT call_id,call_index FROM agent_call_map WHERE node_instance_id=? AND turn=? AND rig_call_id=?")
                                .bind(node_id).bind(saved_turn).bind(call.id.to_string()).fetch_one(&mut *tx).await?;
                            let call_id: crate::CallId = map.get(0);
                            let inserted = sqlx::query("INSERT OR IGNORE INTO calls(id,run_id,step_index,tool_id,version,input,status,turn_id,call_index,node_instance_id,kind) VALUES(?,?,?,?,?,?,'waiting_child',?,?,?,'delegate')")
                                .bind(&call_id).bind(run_id).bind(saved_turn).bind(tool_id).bind(&binding.address.agent().version).bind(encode(&input)?)
                                .bind(saved_turn).bind(map.get::<i64,_>(1)).bind(node_id).execute(&mut *tx).await?;
                            if inserted.rows_affected() == 0 {
                                let links:i64=sqlx::query_scalar("SELECT COUNT(*) FROM child_invocations WHERE parent_call_id=? AND parent_run_id=? AND parent_node_id=? AND origin_kind='agent_tool'").bind(&call_id).bind(run_id).bind(node_id).fetch_one(&mut *tx).await?;
                                if links != 1 {
                                    return Err(Error::Conflict(
                                        "existing delegation call is missing original child ledger"
                                            .into(),
                                    ));
                                }
                            }
                            let child = self
                                .prepare_agent_child_in_tx(
                                    &mut tx, run_id, node_id, &call_id, binding, task,
                                )
                                .await?;
                            if inserted.rows_affected() == 1 {
                                Self::save(&mut tx,&mut run,crate::EventKind::ToolCall,json!({"call_id":call_id,"kind":"delegate","child_invocation_id":child.id,"tool_id":tool_id,"input":input,"node_instance_id":node_id})).await?;
                            }
                            continue;
                        }
                        let tool = scope_tools
                            .iter()
                            .find(|tool| tool.definition.id == tool_id)
                            .ok_or_else(|| Error::Conflict("tool not in snapshot".into()))?;
                        if !agent.tools.iter().any(|id| id == tool_id) {
                            return Err(Error::Invalid(
                                "model invoked an unauthorized tool".into(),
                            ));
                        }
                        if !tool.definition.require_approval {
                            continue;
                        }
                        let map = sqlx::query("SELECT call_id,call_index FROM agent_call_map WHERE node_instance_id=? AND turn=? AND rig_call_id=?")
                            .bind(node_id).bind(saved_turn).bind(call.id.to_string()).fetch_one(&mut *tx).await?;
                        let call_id: crate::CallId = map.get(0);
                        let exists: i64 =
                            sqlx::query_scalar("SELECT COUNT(*) FROM calls WHERE id=?")
                                .bind(&call_id)
                                .fetch_one(&mut *tx)
                                .await?;
                        if exists != 0 {
                            continue;
                        }
                        all_new = false;
                        let input = call.function.arguments_value();
                        tool.validate_input(&input)?;
                        sqlx::query("INSERT INTO calls (id,run_id,step_index,tool_id,version,input,status,output,turn_id,call_index,node_instance_id) VALUES (?,?,?,?,?,?,'pending',NULL,?,?,?)")
                            .bind(&call_id).bind(run_id).bind(saved_turn).bind(tool_id).bind(&tool.definition.version).bind(encode(&input)?)
                            .bind(saved_turn).bind(map.get::<i64,_>(1)).bind(node_id).execute(&mut *tx).await?;
                        let approval = Approval {
                            id: typed_id(IdKind::Approval),
                            run_id: run_id.into(),
                            call_id,
                            tool_id: tool_id.into(),
                            input,
                            definition_version: tool.definition.version.clone(),
                            status: ApprovalStatus::Pending,
                            reason: None,
                        };
                        sqlx::query("INSERT INTO approvals VALUES (?,?,?)")
                            .bind(&approval.id)
                            .bind(run_id)
                            .bind(encode(&approval)?)
                            .execute(&mut *tx)
                            .await?;
                        run.pending_approvals.push(approval.clone());
                        requested_approvals.push(approval);
                    }
                    let mut selected = None;
                    let mut selected_index = 0;
                    let mut readonly_batch = Vec::new();
                    for (index, pending) in calls.into_iter().enumerate() {
                        match &pending {
                            PendingToolCall::Execute(exec) => {
                                let status: Option<String> = if all_new {
                                    None
                                } else {
                                    sqlx::query_scalar("SELECT c.status FROM calls c JOIN agent_call_map m ON m.call_id=c.id WHERE m.node_instance_id=? AND m.turn=? AND m.rig_call_id=?")
                                        .bind(node_id).bind(saved_turn).bind(exec.tool_call().id.to_string()).fetch_optional(&mut *tx).await?
                                };
                                if matches!(
                                    status.as_deref(),
                                    Some("pending" | "waiting_child" | "script_waiting")
                                ) {
                                    continue;
                                }
                                let tool_name = exec.tool_call().function.name.as_str();
                                let is_eligible_readonly = agent.max_concurrent_tools > 1
                                    && matches!(status.as_deref(), None | Some("approved"))
                                    && agent.tools.iter().any(|id| id == tool_name)
                                    && scope_tools
                                        .iter()
                                        .find(|tool| tool.definition.id == tool_name)
                                        .is_some_and(|tool| {
                                            tool.definition.read_only
                                                && !tool.definition.require_approval
                                                && matches!(
                                                    tool.execution,
                                                    crate::registry::ToolExecution::External
                                                )
                                        });
                                if selected.is_none() {
                                    selected = Some(pending.clone());
                                    selected_index = index;
                                    if !is_eligible_readonly {
                                        break;
                                    }
                                    readonly_batch.push(exec.clone());
                                    if readonly_batch.len() >= agent.max_concurrent_tools {
                                        break;
                                    }
                                } else if is_eligible_readonly {
                                    readonly_batch.push(exec.clone());
                                    if readonly_batch.len() >= agent.max_concurrent_tools {
                                        break;
                                    }
                                } else {
                                    break;
                                }
                            }
                            _ => {
                                if selected.is_none() {
                                    selected = Some(pending);
                                }
                                break;
                            }
                        }
                    }
                    // One call goes on in this transaction until it is marked as started: nothing
                    // happens outside before that, and every commit costs a flush to disk.
                    let goes_on = readonly_batch.len() < 2
                        && matches!(&selected, Some(PendingToolCall::Execute(_)));
                    let status = if all_new
                        && goes_on
                        && !Self::other_work_matters(&mut tx, run_id, node_id).await?
                    {
                        // The node is marked as running together with the call.
                        RunStatus::Running
                    } else {
                        Self::reconcile_agent_scope(&mut tx, run_id, node_id).await?;
                        if selected.is_some() {
                            // Approved calls, approval-free calls without ledger entries and malformed feedback are all runnable work.
                            sqlx::query("UPDATE node_instances SET status=?,revision=revision+1,updated_at=? WHERE id=? AND status!=? AND status!=?")
                            .bind(encode(&crate::NodeStatus::Running)?).bind(now()).bind(node_id)
                            .bind(encode(&crate::NodeStatus::OutcomeUnknown)?).bind(encode(&crate::NodeStatus::Running)?)
                            .execute(&mut *tx).await?;
                        }
                        let unknown: i64 = sqlx::query_scalar(
                            "SELECT COUNT(*) FROM calls WHERE run_id=? AND status='unknown'",
                        )
                        .bind(run_id)
                        .fetch_one(&mut *tx)
                        .await?;
                        let running: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM node_instances WHERE run_id=? AND status=? AND kind IN (?,?)")
                        .bind(run_id).bind(encode(&crate::NodeStatus::Running)?).bind(encode(&crate::NodeKind::Agent)?).bind(encode(&crate::NodeKind::Tool)?).fetch_one(&mut *tx).await?;
                        let waiting: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM child_invocations WHERE parent_run_id=? AND applied=0").bind(run_id).fetch_one(&mut *tx).await?;
                        let manual: i64 = sqlx::query_scalar("SELECT (SELECT COUNT(*) FROM calls WHERE run_id=? AND status IN ('pending','script_waiting')) + (SELECT COUNT(*) FROM child_invocations WHERE parent_run_id=? AND applied=0 AND json_extract(data,'$.snapshot.status')='suspended')").bind(run_id).bind(run_id).fetch_one(&mut *tx).await?;
                        if unknown > 0 {
                            RunStatus::OutcomeUnknown
                        } else if running > 0 {
                            RunStatus::Running
                        } else if manual > 0 || waiting == 0 {
                            RunStatus::Suspended
                        } else {
                            RunStatus::Running
                        }
                    };
                    let status_changed = run.status != status;
                    run.status = status.clone();
                    if requested_approvals.is_empty() && status_changed {
                        Self::save(
                            &mut tx,
                            &mut run,
                            crate::EventKind::RuzaRunStatus,
                            json!({"status":status,"output":null,"error":null}),
                        )
                        .await?;
                    }
                    for approval in requested_approvals {
                        Self::save(
                            &mut tx,
                            &mut run,
                            crate::EventKind::ToolCallApproval,
                            json!({"approval":approval}),
                        )
                        .await?;
                    }
                    let mut accepted = None;
                    if goes_on {
                        accepted = Some(tx);
                    } else {
                        tx.commit().await?;
                        self.wake();
                    }
                    let Some(pending) = selected else {
                        return Ok(());
                    };
                    if readonly_batch.len() >= 2 {
                        use futures::FutureExt;
                        use rig_core::tool::ToolExecutionError;
                        struct ClaimedReadOnlyCall {
                            wire_id: String,
                            call_id: crate::CallId,
                            tool_id: String,
                            tool: crate::registry::Tool,
                            input: serde_json::Value,
                            tool_attempt: String,
                            context: crate::ToolContext,
                        }
                        let mut prepared_batch = Vec::with_capacity(readonly_batch.len());
                        for exec in readonly_batch {
                            let call = exec.tool_call();
                            let wire_id = call.id.to_string();
                            let tool_id = call.function.name.as_str().to_owned();
                            if !agent.tools.contains(&tool_id) {
                                return Err(Error::Invalid(
                                    "model invoked an unauthorized tool".into(),
                                ));
                            }
                            let input = call.function.arguments_value();
                            let tool = scope_tools
                                .iter()
                                .find(|tool| tool.definition.id == tool_id)
                                .ok_or_else(|| Error::Conflict("tool not in snapshot".into()))?
                                .clone();
                            tool.validate_input(&input)?;
                            prepared_batch.push((wire_id, tool_id, tool, input));
                        }
                        let mut tx = self.begin_write().await?;
                        let request = &verified_scope.request;
                        let mut claimed = Vec::with_capacity(prepared_batch.len());
                        let mut abort_claim_batch = false;
                        let claim_outcome: Result<()> = async {
                            for (wire_id, tool_id, tool, input) in prepared_batch {
                                tool.validate_request_context(&request.request_context)?;
                                let map = sqlx::query("SELECT call_id,call_index FROM agent_call_map WHERE node_instance_id=? AND turn=? AND rig_call_id=?")
                                    .bind(node_id)
                                    .bind(saved_turn)
                                    .bind(&wire_id)
                                    .fetch_one(&mut *tx)
                                    .await?;
                                let call_id: crate::CallId = map.get(0);
                                let call_index: i64 = map.get(1);
                                let existing = sqlx::query(
                                    "SELECT version,input,status,tool_id,kind FROM calls WHERE id=?",
                                )
                                .bind(&call_id)
                                .fetch_optional(&mut *tx)
                                .await?;
                                if let Some(row) = existing {
                                    if CallKind::parse(row.get::<&str, _>(4))? != CallKind::Tool {
                                        return Err(Error::Conflict(
                                            "cannot replay delegation as a regular tool".into(),
                                        ));
                                    }
                                    if row.get::<String, _>(0) != tool.definition.version
                                        || row.get::<String, _>(3) != tool_id
                                        || decode::<serde_json::Value>(row.get(1))? != input
                                    {
                                        return Err(Error::Conflict(
                                            "tool version or arguments have changed".into(),
                                        ));
                                    }
                                    let status: String = row.get(2);
                                    if status != "approved" {
                                        abort_claim_batch = true;
                                        return Ok(());
                                    }
                                } else {
                                    sqlx::query("INSERT INTO calls (id,run_id,step_index,tool_id,version,input,status,output,turn_id,call_index,node_instance_id) VALUES (?,?,?,?,?,?,'approved',NULL,?,?,?)")
                                        .bind(&call_id)
                                        .bind(run_id)
                                        .bind(saved_turn)
                                        .bind(&tool_id)
                                        .bind(&tool.definition.version)
                                        .bind(encode(&input)?)
                                        .bind(saved_turn)
                                        .bind(call_index)
                                        .bind(node_id)
                                        .execute(&mut *tx)
                                        .await?;
                                }
                                let tool_attempt = typed_id(IdKind::Attempt);
                                let updated = sqlx::query("UPDATE calls SET status='started',attempt_no=attempt_no+1,current_attempt_id=? WHERE id=? AND status='approved'")
                                    .bind(&tool_attempt)
                                    .bind(&call_id)
                                    .execute(&mut *tx)
                                    .await?;
                                if updated.rows_affected() != 1 {
                                    return Err(Error::Conflict(
                                        "tool call state has changed".into(),
                                    ));
                                }
                                self.reserve_budget_in_tx(&mut tx, &run.id, 0, 1, 0, Some(0))
                                    .await?;
                                sqlx::query("INSERT INTO tool_attempts(call_id,attempt_id,attempt_no,status,error,next_retry_at) SELECT id,?,attempt_no,'started',NULL,NULL FROM calls WHERE id=?")
                                    .bind(&tool_attempt)
                                    .bind(&call_id)
                                    .execute(&mut *tx)
                                    .await?;
                                let attempt_no: i64 =
                                    sqlx::query_scalar("SELECT attempt_no FROM calls WHERE id=?")
                                        .bind(&call_id)
                                        .fetch_one(&mut *tx)
                                        .await?;
                                Self::save(
                                    &mut tx,
                                    &mut run,
                                    crate::EventKind::ToolCall,
                                    json!({"call_id":call_id,"kind":"tool","step_id":call_id,"tool_id":tool_id,"input":input,"attempt":attempt_no,"attempt_id":tool_attempt,"node_instance_id":node_id}),
                                )
                                .await?;
                                let context = self
                                    .begin_tool_context(&mut tx, run_id, &call_id, &tool_attempt)
                                    .await?;
                                claimed.push(ClaimedReadOnlyCall {
                                    wire_id,
                                    call_id,
                                    tool_id,
                                    tool,
                                    input,
                                    tool_attempt,
                                    context,
                                });
                            }
                            sqlx::query("UPDATE node_instances SET status=?,revision=revision+1,updated_at=? WHERE id=?")
                                .bind(encode(&crate::NodeStatus::Running)?)
                                .bind(now())
                                .bind(node_id)
                                .execute(&mut *tx)
                                .await?;
                            run.status = RunStatus::Running;
                            Ok(())
                        }
                        .await;
                        if let Err(error) = claim_outcome {
                            for item in &claimed {
                                self.finish_tool_attempt(&item.call_id, &item.tool_attempt);
                            }
                            return Err(error);
                        }
                        if abort_claim_batch {
                            for item in &claimed {
                                self.finish_tool_attempt(&item.call_id, &item.tool_attempt);
                            }
                            return Ok(());
                        }
                        if let Err(error) = tx.commit().await {
                            for item in &claimed {
                                self.finish_tool_attempt(&item.call_id, &item.tool_attempt);
                            }
                            return Err(error.into());
                        }
                        self.wake();
                        drop(guard);
                        let mut in_flight = futures::stream::FuturesUnordered::new();
                        for (batch_idx, item) in claimed.iter().enumerate() {
                            let tool = item.tool.clone();
                            let context = item.context.clone();
                            let input = item.input.clone();
                            in_flight.push(async move {
                                let outcome = match std::panic::catch_unwind(
                                    std::panic::AssertUnwindSafe(|| tool.run(context, input)),
                                ) {
                                    Ok(fut) => {
                                        match std::panic::AssertUnwindSafe(fut).catch_unwind().await
                                        {
                                            Ok(result) => result,
                                            Err(_) => Err(Error::Internal(
                                                "tool execution panicked".into(),
                                            )),
                                        }
                                    }
                                    Err(_) => {
                                        Err(Error::Internal("tool execution panicked".into()))
                                    }
                                };
                                (batch_idx, outcome)
                            });
                        }
                        let mut results: Vec<Option<Result<serde_json::Value>>> =
                            (0..claimed.len()).map(|_| None).collect();
                        let mut aborted_by_stop = false;
                        let mut aborted_by_shutdown = false;
                        let stop_err: Result<()> = async {
                            let stop_watch = self.wait_agent_stop(run_id);
                            tokio::pin!(stop_watch);
                            loop {
                                tokio::select! {
                                    biased;
                                    _ = self.inner.shutdown.cancelled() => {
                                        aborted_by_shutdown = true;
                                        break;
                                    }
                                    stopped = &mut stop_watch => {
                                        stopped?;
                                        aborted_by_stop = true;
                                        break;
                                    }
                                    next = in_flight.next() => {
                                        match next {
                                            Some((idx, outcome)) => results[idx] = Some(outcome),
                                            None => break,
                                        }
                                    }
                                }
                            }
                            Ok(())
                        }
                        .await;
                        if aborted_by_stop || aborted_by_shutdown || stop_err.is_err() {
                            for item in &claimed {
                                item.context.cancelled.cancel();
                            }
                        }
                        drop(in_flight);
                        guard = self.inner.gate.lock().await;
                        for item in &claimed {
                            self.finish_tool_attempt(&item.call_id, &item.tool_attempt);
                        }
                        stop_err?;
                        run = self.get_run(run_id).await?;
                        let mut tx = self.begin_write().await?;
                        let snapshot: String = sqlx::query_scalar(
                            "SELECT snapshot FROM agent_snapshots WHERE node_instance_id=? AND run_id=?",
                        )
                        .bind(node_id)
                        .bind(run_id)
                        .fetch_one(&mut *tx)
                        .await?;
                        state = committed.take(&mut tx, node_id, &snapshot).await?;
                        let AgentRunStep::CallTools {
                            calls: current_calls,
                        } = state.next_step().map_err(|_| {
                            Error::Conflict(
                                "agent checkpoint is not recoverable on tool completion".into(),
                            )
                        })?
                        else {
                            return Err(Error::Conflict(
                                "agent has no pending call on tool completion".into(),
                            ));
                        };
                        let mut exec_by_wire = current_calls
                            .into_iter()
                            .filter_map(|pending| match pending {
                                PendingToolCall::Execute(exec) => {
                                    Some((exec.tool_call().id.to_string(), exec))
                                }
                                _ => None,
                            })
                            .collect::<std::collections::HashMap<_, _>>();
                        let processor_ctx = if has_tool_result {
                            let req = &verified_scope.request;
                            Some(crate::processors::ProcessorContext {
                                run_id: run_id.to_owned(),
                                node_instance_id: node_id.to_owned(),
                                stage: crate::processors::ProcessorStage::ToolResult,
                                request_context: req.request_context.clone(),
                            })
                        } else {
                            None
                        };
                        let mut answers = Vec::new();
                        let mut answered = None;
                        let mut has_unknown = false;
                        for (idx, item) in claimed.iter().enumerate() {
                            let row = sqlx::query(
                                "SELECT status,current_attempt_id FROM calls WHERE id=?",
                            )
                            .bind(&item.call_id)
                            .fetch_one(&mut *tx)
                            .await?;
                            if row.get::<String, _>(0) != "started"
                                || row.get::<Option<String>, _>(1).as_deref()
                                    != Some(item.tool_attempt.as_str())
                            {
                                continue;
                            }
                            match results[idx].take() {
                                None => {
                                    // Only read-only tools run in a batch.
                                    if aborted_by_stop && !aborted_by_shutdown {
                                        Self::cancel_read_in_tx(&mut tx, &mut run, &item.call_id)
                                            .await?;
                                    }
                                }
                                Some(Ok(mut output)) => {
                                    let post = (|| -> Result<String> {
                                        if let Some(ctx) = &processor_ctx {
                                            output =
                                                self.inner.registry.processors.process_bounded(
                                                    ctx,
                                                    &agent.tool_result_processors,
                                                    output.clone(),
                                                    1024 * 1024,
                                                )?;
                                        }
                                        item.tool.format_model_output(&output)
                                    })();
                                    let model_text = match post {
                                        Ok(text) => text,
                                        Err(error) => {
                                            let body =
                                                error.processor_abort_body().unwrap_or_else(|| {
                                                    crate::ErrorBody {
                                                        code: crate::ErrorCode::ExecutionError,
                                                        message: "tool result processing failed"
                                                            .into(),
                                                    }
                                                });
                                            for remaining in &claimed[idx..] {
                                                let r = sqlx::query(
                                                    "SELECT status,current_attempt_id FROM calls WHERE id=?",
                                                )
                                                .bind(&remaining.call_id)
                                                .fetch_one(&mut *tx)
                                                .await?;
                                                if r.get::<String, _>(0) == "started"
                                                    && r.get::<Option<String>, _>(1).as_deref()
                                                        == Some(remaining.tool_attempt.as_str())
                                                {
                                                    sqlx::query("UPDATE calls SET status='failed',output=NULL WHERE id=? AND status='started' AND current_attempt_id=?")
                                                        .bind(&remaining.call_id)
                                                        .bind(&remaining.tool_attempt)
                                                        .execute(&mut *tx)
                                                        .await?;
                                                    Self::sync_attempt(
                                                        &mut tx,
                                                        &remaining.call_id,
                                                        "failed",
                                                        Some(&body),
                                                    )
                                                    .await?;
                                                }
                                            }
                                            tx.commit().await?;
                                            self.wake();
                                            return Err(error);
                                        }
                                    };
                                    let exec =
                                        exec_by_wire.remove(&item.wire_id).ok_or_else(|| {
                                            Error::Conflict(
                                                "agent has no matching call on tool completion"
                                                    .into(),
                                            )
                                        })?;
                                    let model_text = repeats::with_note(
                                        state.messages(),
                                        exec.tool_call(),
                                        model_text,
                                    );
                                    answers.push(
                                        exec.answer(ToolResult::success(ToolOutput::text(
                                            model_text,
                                        ))),
                                    );
                                    let changed = sqlx::query("UPDATE calls SET status='completed',output=? WHERE id=? AND status='started' AND current_attempt_id=?")
                                        .bind(encode(&output)?)
                                        .bind(&item.call_id)
                                        .bind(&item.tool_attempt)
                                        .execute(&mut *tx)
                                        .await?;
                                    if changed.rows_affected() != 1 {
                                        return Err(Error::Conflict(
                                            "tool attempt has changed".into(),
                                        ));
                                    }
                                    Self::sync_attempt(&mut tx, &item.call_id, "completed", None)
                                        .await?;
                                    Self::save(
                                        &mut tx,
                                        &mut run,
                                        crate::EventKind::ToolResult,
                                        json!({"call_id":item.call_id,"output":output,"error":null}),
                                    )
                                    .await?;
                                }
                                Some(Err(Error::KnownToolFailure {
                                    code,
                                    message,
                                    retryable,
                                })) => {
                                    let exec =
                                        exec_by_wire.remove(&item.wire_id).ok_or_else(|| {
                                            Error::Conflict(
                                                "agent has no matching call on tool completion"
                                                    .into(),
                                            )
                                        })?;
                                    let feedback = format!("Tool error ({code}): {message}");
                                    let exec_error = ToolExecutionError::other(feedback)
                                        .with_code(code.as_str())
                                        .with_retryable(retryable);
                                    answers.push(exec.answer(ToolResult::failed(exec_error)));
                                    let error_body = crate::ErrorBody {
                                        code: code.clone(),
                                        message: message.clone(),
                                    };
                                    let changed = sqlx::query("UPDATE calls SET status='failed',output=NULL WHERE id=? AND status='started' AND current_attempt_id=?")
                                        .bind(&item.call_id)
                                        .bind(&item.tool_attempt)
                                        .execute(&mut *tx)
                                        .await?;
                                    if changed.rows_affected() != 1 {
                                        return Err(Error::Conflict(
                                            "tool attempt has changed".into(),
                                        ));
                                    }
                                    Self::sync_attempt(
                                        &mut tx,
                                        &item.call_id,
                                        "failed",
                                        Some(&error_body),
                                    )
                                    .await?;
                                    Self::save(
                                        &mut tx,
                                        &mut run,
                                        crate::EventKind::ToolError,
                                        json!({"call_id":item.call_id,"tool_id":item.tool_id,"code":code,"error":message}),
                                    )
                                    .await?;
                                }
                                Some(Err(error)) => {
                                    let changed = sqlx::query("UPDATE calls SET status='unknown' WHERE id=? AND status='started' AND current_attempt_id=?")
                                        .bind(&item.call_id)
                                        .bind(&item.tool_attempt)
                                        .execute(&mut *tx)
                                        .await?;
                                    if changed.rows_affected() != 1 {
                                        return Err(Error::Conflict(
                                            "tool attempt has changed".into(),
                                        ));
                                    }
                                    Self::sync_attempt(&mut tx, &item.call_id, "unknown", None)
                                        .await?;
                                    run.status = RunStatus::OutcomeUnknown;
                                    has_unknown = true;
                                    Self::save(
                                        &mut tx,
                                        &mut run,
                                        crate::EventKind::RuzaToolOutcomeUnknown,
                                        json!({"call_id":item.call_id,"kind":"tool","tool_id":item.tool_id,"input":item.input,"reason":error.to_string()}),
                                    )
                                    .await?;
                                }
                            }
                        }
                        if !answers.is_empty() {
                            state
                                .answer_all(answers)
                                .map_err(|e| Error::Internal(e.to_string()))?;
                            let stored = committed.store(&mut tx, node_id, &state).await?;
                            sqlx::query(
                                "UPDATE agent_snapshots SET snapshot=? WHERE node_instance_id=? AND run_id=?",
                            )
                            .bind(&stored)
                            .bind(node_id)
                            .bind(run_id)
                            .execute(&mut *tx)
                            .await?;
                            answered = Some(stored);
                        }
                        if has_unknown || aborted_by_stop || aborted_by_shutdown {
                            Self::reconcile_agent_scope(&mut tx, run_id, node_id).await?;
                            if aborted_by_stop {
                                Self::reconcile_stop(&mut tx, &mut run).await?;
                            }
                        }
                        tx.commit().await?;
                        #[cfg(feature = "test-hooks")]
                        crate::runtime::test_commit_barrier().await?;
                        self.wake();
                        if has_unknown || aborted_by_stop || aborted_by_shutdown {
                            return Ok(());
                        }
                        if let Some(stored) = answered {
                            committed.keep(stored, state);
                        }
                        continue;
                    }
                    let exec = match pending {
                        PendingToolCall::Execute(exec) => exec,
                        PendingToolCall::Malformed(call) => {
                            let invalid_id = call.id().to_string();
                            state
                                .answer(call.answer(None))
                                .map_err(|e| Error::Internal(e.to_string()))?;
                            let mut tx = self.begin_write().await?;
                            sqlx::query(
                                "UPDATE agent_snapshots SET snapshot=? WHERE node_instance_id=?",
                            )
                            .bind(committed.store(&mut tx, node_id, &state).await?)
                            .bind(node_id)
                            .execute(&mut *tx)
                            .await?;
                            Self::save(
                                &mut tx,
                                &mut run,
                                crate::EventKind::RuzaToolInvalid,
                                json!({"tool_call_id":invalid_id,"reason":"invalid argument format"}),
                            )
                            .await?;
                            tx.commit().await?;
                            self.wake();
                            continue;
                        }
                        _ => return Err(Error::Invalid("unknown tool call type".into())),
                    };
                    let call = exec.tool_call();
                    let wire_id = call.id.to_string();
                    let tool_id = call.function.name.as_str().to_owned();
                    if !agent.tools.contains(&tool_id) {
                        return Err(Error::Invalid("model invoked an unauthorized tool".into()));
                    }
                    let input = call.function.arguments_value();
                    let tool = scope_tools
                        .iter()
                        .find(|tool| tool.definition.id == tool_id)
                        .ok_or_else(|| Error::Conflict("tool not in snapshot".into()))?
                        .clone();
                    let mut tx = match accepted.take() {
                        Some(tx) => tx,
                        None => self.begin_write().await?,
                    };
                    let (call_id, existing) = if all_new {
                        let call_id = format!("{node_id}:{saved_turn}:{selected_index}");
                        (crate::CallId::from(call_id), None)
                    } else {
                        let call_id: crate::CallId = sqlx::query_scalar("SELECT call_id FROM agent_call_map WHERE node_instance_id=? AND turn=? AND rig_call_id=?")
                            .bind(node_id)
                            .bind(saved_turn)
                            .bind(wire_id)
                            .fetch_one(&mut *tx)
                            .await?;
                        let existing = sqlx::query(
                            "SELECT version,input,status,output,tool_id,kind FROM calls WHERE id=?",
                        )
                        .bind(&call_id)
                        .fetch_optional(&mut *tx)
                        .await?;
                        (call_id, existing)
                    };
                    #[cfg(feature = "code-mode")]
                    let mut resumed_script = false;
                    #[cfg(not(feature = "code-mode"))]
                    let resumed_script = false;
                    if let Some(row) = existing {
                        if CallKind::parse(row.get::<&str, _>(5))? != CallKind::Tool {
                            return Err(Error::Conflict(
                                "cannot replay delegation as a regular tool".into(),
                            ));
                        }
                        if row.get::<String, _>(0) != tool.definition.version
                            || row.get::<String, _>(4) != tool_id
                            || decode::<serde_json::Value>(row.get(1))? != input
                        {
                            return Err(Error::Conflict(
                                "tool version or arguments have changed".into(),
                            ));
                        }
                        let status: String = row.get(2);
                        if status == "completed" {
                            let output: serde_json::Value = decode(row.get(3))?;
                            let model_text = repeats::with_note(
                                state.messages(),
                                exec.tool_call(),
                                tool.format_model_output(&output)?,
                            );
                            state
                                .answer(
                                    exec.answer(ToolResult::success(ToolOutput::text(model_text))),
                                )
                                .map_err(|e| Error::Internal(e.to_string()))?;
                            sqlx::query(
                                "UPDATE agent_snapshots SET snapshot=? WHERE node_instance_id=?",
                            )
                            .bind(committed.store(&mut tx, node_id, &state).await?)
                            .bind(node_id)
                            .execute(&mut *tx)
                            .await?;
                            tx.commit().await?;
                            continue;
                        }
                        #[cfg(feature = "code-mode")]
                        if status == "script_ready"
                            && tool.execution == crate::registry::ToolExecution::CodeMode
                        {
                            resumed_script = true;
                        }
                        if status != "approved" && !resumed_script {
                            tx.commit().await?;
                            self.wake();
                            return Ok(());
                        }
                    } else {
                        tool.validate_input(&input)?;
                        let call_index: i64 = call_id
                            .rsplit(':')
                            .next()
                            .and_then(|value| value.parse().ok())
                            .ok_or_else(|| Error::Internal("invalid tool call ID".into()))?;
                        sqlx::query("INSERT INTO calls (id,run_id,step_index,tool_id,version,input,status,output,turn_id,call_index,node_instance_id) VALUES (?,?,?,?,?,?,?,NULL,?,?,?)")
                            .bind(&call_id)
                            .bind(run_id)
                            .bind(saved_turn)
                            .bind(&tool_id)
                            .bind(&tool.definition.version)
                            .bind(encode(&input)?)
                            .bind(if tool.definition.require_approval {
                                "pending"
                            } else {
                                "approved"
                            })
                            .bind(saved_turn)
                            .bind(call_index).bind(node_id)
                            .execute(&mut *tx)
                            .await?;
                    }
                    tool.validate_input(&input)?;
                    let background_target =
                        if tool.execution == crate::registry::ToolExecution::BackgroundWorkflow {
                            let target = tool.background_workflow.clone().ok_or_else(|| {
                                Error::Internal("background workflow target is missing".into())
                            })?;
                            // This reads through another connection, which must not be waited for
                            // while holding the write lock.
                            tx.commit().await?;
                            let snapshot = self
                                .workflow_definition_snapshot(&target.id, &target.version)
                                .await?;
                            tx = self.begin_write().await?;
                            Some((target, snapshot))
                        } else {
                            None
                        };
                    let request = &verified_scope.request;
                    tool.validate_request_context(&request.request_context)?;
                    let tool_attempt = if resumed_script {
                        let attempt: String = sqlx::query_scalar("UPDATE calls SET status='started' WHERE id=? AND status='script_ready' AND current_attempt_id IS NOT NULL RETURNING current_attempt_id")
                            .bind(&call_id).fetch_optional(&mut *tx).await?
                            .ok_or_else(|| Error::Conflict("script checkpoint claim has changed".into()))?;
                        attempt
                    } else {
                        let attempt = typed_id(IdKind::Attempt);
                        let attempt_no: i64 = sqlx::query_scalar("UPDATE calls SET status='started',attempt_no=attempt_no+1,current_attempt_id=? WHERE id=? AND status='approved' RETURNING attempt_no")
                            .bind(&attempt)
                            .bind(&call_id)
                            .fetch_optional(&mut *tx)
                            .await?
                            .ok_or_else(|| {
                                Error::Conflict("tool call state has changed".into())
                            })?;
                        self.reserve_budget_in_tx(&mut tx, &run.id, 0, 1, 0, Some(0))
                            .await?;
                        sqlx::query("INSERT INTO tool_attempts(call_id,attempt_id,attempt_no,status,error,next_retry_at) VALUES (?,?,?,'started',NULL,NULL)")
                            .bind(&call_id)
                            .bind(&attempt)
                            .bind(attempt_no)
                            .execute(&mut *tx)
                            .await?;
                        Self::save(
                            &mut tx,
                            &mut run,
                            crate::EventKind::ToolCall,
                            json!({"call_id":call_id,"kind":"tool","step_id":call_id,"tool_id":tool_id,"input":input,"attempt":attempt_no,"attempt_id":attempt,"node_instance_id":node_id}),
                        ).await?;
                        attempt
                    };
                    sqlx::query("UPDATE node_instances SET status=?,revision=revision+1,updated_at=? WHERE id=?").bind(encode(&crate::NodeStatus::Running)?).bind(now()).bind(node_id).execute(&mut *tx).await?;
                    run.status = RunStatus::Running;
                    if let Some((target, snapshot)) = background_target {
                        let launch = self
                            .enqueue_background_workflow_in_tx(
                                &mut tx,
                                &run,
                                &call_id,
                                &target,
                                &snapshot,
                                input.get("input").ok_or_else(|| {
                                    Error::Invalid("background workflow input is missing".into())
                                })?,
                            )
                            .await;
                        let (output, error, answer) = match launch {
                            Ok(task_id) => {
                                let output = json!({"task_id": task_id});
                                let text = tool.format_model_output(&output)?;
                                (
                                    Some(output),
                                    None,
                                    ToolResult::success(ToolOutput::text(text)),
                                )
                            }
                            Err(Error::KnownToolFailure { code, message, .. }) => {
                                let answer = ToolResult::failed(
                                    rig_core::tool::ToolExecutionError::permission_denied(
                                        message.clone(),
                                    ),
                                );
                                (None, Some(crate::ErrorBody { code, message }), answer)
                            }
                            Err(error) => return Err(error),
                        };
                        let status = if error.is_some() {
                            "failed"
                        } else {
                            "completed"
                        };
                        state
                            .answer(exec.answer(answer))
                            .map_err(|e| Error::Internal(e.to_string()))?;
                        sqlx::query("UPDATE calls SET status=?,output=? WHERE id=? AND status='started' AND current_attempt_id=?")
                            .bind(status).bind(output.as_ref().map(encode).transpose()?)
                            .bind(&call_id).bind(&tool_attempt).execute(&mut *tx).await?;
                        Self::sync_attempt(&mut tx, &call_id, status, error.as_ref()).await?;
                        sqlx::query("UPDATE agent_snapshots SET snapshot=? WHERE node_instance_id=? AND run_id=?")
                            .bind(committed.store(&mut tx, node_id, &state).await?).bind(node_id).bind(run_id)
                            .execute(&mut *tx).await?;
                        Self::save(
                            &mut tx,
                            &mut run,
                            crate::EventKind::ToolResult,
                            json!({"call_id":call_id,"output":output,"error":error}),
                        )
                        .await?;
                        #[cfg(feature = "test-hooks")]
                        crate::harness::background::test_barrier("launch_before").await?;
                        tx.commit().await?;
                        #[cfg(feature = "test-hooks")]
                        crate::harness::background::test_barrier("launch_after").await?;
                        self.wake();
                        continue;
                    }
                    let needs_context = match tool.execution {
                        crate::registry::ToolExecution::External => true,
                        #[cfg(feature = "code-mode")]
                        crate::registry::ToolExecution::CodeMode => true,
                        _ => false,
                    };
                    let context = if needs_context {
                        Some(
                            self.begin_tool_context(&mut tx, run_id, &call_id, &tool_attempt)
                                .await?,
                        )
                    } else {
                        None
                    };
                    if let Err(error) = tx.commit().await {
                        if context.is_some() {
                            self.finish_tool_attempt(&call_id, &tool_attempt);
                        }
                        return Err(error.into());
                    }
                    self.wake();
                    if matches!(
                        tool.execution,
                        crate::registry::ToolExecution::WorkingMemoryUpdate { .. }
                    ) {
                        self.complete_memory_tool(
                            &mut run,
                            node_id,
                            &call_id,
                            &tool_attempt,
                            &mut state,
                            exec,
                        )
                        .await?;
                        continue;
                    }
                    let context =
                        context.ok_or_else(|| Error::Internal("tool context is missing".into()))?;
                    drop(guard);
                    let result = match tool.execution {
                        #[cfg(feature = "code-mode")]
                        crate::registry::ToolExecution::CodeMode => {
                            let backend = tool.code_mode_backend.clone().ok_or_else(|| {
                                Error::Internal("code mode backend is missing".into())
                            })?;
                            let resumable = backend.supports_resumable_writes();
                            let tools =
                                crate::code_mode::script_tool_refs(scope_tools, agent, resumable);
                            self.execute_code_mode(
                                context,
                                input.clone(),
                                tools,
                                backend,
                                agent.tool_result_processors.clone(),
                            )
                            .await
                        }
                        _ => tool.run(context, input.clone()).await,
                    };
                    guard = self.inner.gate.lock().await;
                    self.finish_tool_attempt(&call_id, &tool_attempt);
                    run = self.get_run(run_id).await?;
                    let row = sqlx::query("SELECT status,current_attempt_id FROM calls WHERE id=?")
                        .bind(&call_id)
                        .fetch_one(&self.inner.pool)
                        .await?;
                    if row.get::<String, _>(0) != "started"
                        || row.get::<Option<String>, _>(1).as_deref() != Some(&tool_attempt)
                    {
                        return Ok(());
                    }
                    let mut output = match result {
                        Ok(output) => output,
                        #[cfg(feature = "code-mode")]
                        Err(error)
                            if tool.execution == crate::registry::ToolExecution::CodeMode
                                && crate::code_mode::is_approval_pending(&error) =>
                        {
                            let mut tx = self.begin_write().await?;
                            let changed = sqlx::query("UPDATE calls SET status='script_waiting' WHERE id=? AND status='started' AND current_attempt_id=?")
                                .bind(&call_id).bind(&tool_attempt).execute(&mut *tx).await?;
                            if changed.rows_affected() != 1 {
                                return Err(Error::Conflict(
                                    "script checkpoint has changed".into(),
                                ));
                            }
                            Self::reconcile_agent_scope(&mut tx, run_id, node_id).await?;
                            Self::publish_code_mode_approvals(&mut tx, &mut run, &call_id).await?;
                            tx.commit().await?;
                            self.wake();
                            // Continue the batch so unrelated ready calls are not stranded.
                            continue;
                        }
                        #[cfg(feature = "code-mode")]
                        Err(error)
                            if tool.execution == crate::registry::ToolExecution::CodeMode
                                && (error.processor_abort_body().is_some()
                                    || matches!(&error, Error::KnownToolFailure { code, .. } if code.as_str() == "code_mode_projection_failed")) =>
                        {
                            let body =
                                error
                                    .processor_abort_body()
                                    .unwrap_or_else(|| crate::ErrorBody {
                                        code: crate::ErrorCode::ExecutionError,
                                        message: "code mode tool result processing failed".into(),
                                    });
                            let mut tx = self.begin_write().await?;
                            let changed = sqlx::query("UPDATE calls SET status='failed',output=NULL WHERE id=? AND status='started' AND current_attempt_id=?")
                                .bind(&call_id).bind(&tool_attempt).execute(&mut *tx).await?;
                            if changed.rows_affected() != 1 {
                                return Err(Error::Conflict("tool attempt has changed".into()));
                            }
                            Self::sync_attempt(&mut tx, &call_id, "failed", Some(&body)).await?;
                            tx.commit().await?;
                            self.wake();
                            return Err(error);
                        }
                        Err(Error::KnownToolFailure {
                            code,
                            message,
                            retryable,
                        }) => {
                            let mut tx = self.begin_write().await?;
                            let snapshot: String = sqlx::query_scalar(
                                "SELECT snapshot FROM agent_snapshots WHERE node_instance_id=? AND run_id=?",
                            )
                            .bind(node_id)
                            .bind(run_id)
                            .fetch_one(&mut *tx)
                            .await?;
                            state = committed.take(&mut tx, node_id, &snapshot).await?;
                            let original_wire_id = exec.tool_call().id.to_string();
                            let AgentRunStep::CallTools { calls } =
                                state.next_step().map_err(|_| {
                                    Error::Conflict(
                                        "agent checkpoint is not recoverable on tool completion"
                                            .into(),
                                    )
                                })?
                            else {
                                return Err(Error::Conflict(
                                    "agent has no pending call on tool completion".into(),
                                ));
                            };
                            let exec = calls
                                .into_iter()
                                .find_map(|pending| match pending {
                                    PendingToolCall::Execute(exec)
                                        if exec.tool_call().id.to_string() == original_wire_id =>
                                    {
                                        Some(exec)
                                    }
                                    _ => None,
                                })
                                .ok_or_else(|| {
                                    Error::Conflict(
                                        "agent has no matching call on tool completion".into(),
                                    )
                                })?;
                            let feedback = format!("Tool error ({code}): {message}");
                            let exec_error = rig_core::tool::ToolExecutionError::other(feedback)
                                .with_code(code.as_str())
                                .with_retryable(retryable);
                            state
                                .answer(exec.answer(ToolResult::failed(exec_error)))
                                .map_err(|e| Error::Internal(e.to_string()))?;
                            let error_body = crate::ErrorBody {
                                code: code.clone(),
                                message: message.clone(),
                            };
                            let changed = sqlx::query("UPDATE calls SET status='failed',output=NULL WHERE id=? AND status='started' AND current_attempt_id=?")
                                .bind(&call_id)
                                .bind(&tool_attempt)
                                .execute(&mut *tx)
                                .await?;
                            if changed.rows_affected() != 1 {
                                return Err(Error::Conflict("tool attempt has changed".into()));
                            }
                            sqlx::query(
                                "UPDATE agent_snapshots SET snapshot=? WHERE node_instance_id=?",
                            )
                            .bind(committed.store(&mut tx, node_id, &state).await?)
                            .bind(node_id)
                            .execute(&mut *tx)
                            .await?;
                            Self::sync_attempt(&mut tx, &call_id, "failed", Some(&error_body))
                                .await?;
                            Self::save(
                                &mut tx,
                                &mut run,
                                crate::EventKind::ToolError,
                                json!({"call_id":call_id,"tool_id":tool_id,"code":code,"error":message}),
                            )
                            .await?;
                            tx.commit().await?;
                            #[cfg(feature = "test-hooks")]
                            crate::runtime::test_commit_barrier().await?;
                            self.wake();
                            continue;
                        }
                        Err(error) => {
                            let mut tx = self.begin_write().await?;
                            let changed = sqlx::query("UPDATE calls SET status='unknown' WHERE id=? AND status='started' AND current_attempt_id=?")
                                .bind(&call_id).bind(&tool_attempt).execute(&mut *tx).await?;
                            if changed.rows_affected() != 1 {
                                return Err(Error::Conflict("tool attempt has changed".into()));
                            }
                            Self::sync_attempt(&mut tx, &call_id, "unknown", None).await?;
                            run.status = RunStatus::OutcomeUnknown;
                            Self::reconcile_agent_scope(&mut tx, run_id, node_id).await?;
                            Self::save(&mut tx, &mut run, crate::EventKind::RuzaToolOutcomeUnknown, json!({"call_id":call_id,"kind":"tool","tool_id":tool_id,"input":input,"reason":error.to_string()})).await?;
                            tx.commit().await?;
                            self.wake();
                            return Ok(());
                        }
                    };
                    let mut tx = self.begin_write().await?;
                    let post_result: Result<String> = async {
                        if has_tool_result {
                            let req = &verified_scope.request;
                            let ctx = crate::processors::ProcessorContext {
                                run_id: run_id.to_owned(),
                                node_instance_id: node_id.to_owned(),
                                stage: crate::processors::ProcessorStage::ToolResult,
                                request_context: req.request_context.clone(),
                            };
                            output = self.inner.registry.processors.process_bounded(
                                &ctx,
                                &agent.tool_result_processors,
                                output.clone(),
                                1024 * 1024,
                            )?;
                        }
                        tool.format_model_output(&output)
                    }
                    .await;
                    let model_text = match post_result {
                        Ok(text) => text,
                        Err(error) => {
                            let body =
                                error
                                    .processor_abort_body()
                                    .unwrap_or_else(|| crate::ErrorBody {
                                        code: crate::ErrorCode::ExecutionError,
                                        message: "tool result processing failed".into(),
                                    });
                            sqlx::query("UPDATE calls SET status='failed',output=NULL WHERE id=? AND status='started' AND current_attempt_id=?")
                                .bind(&call_id)
                                .bind(&tool_attempt)
                                .execute(&mut *tx)
                                .await?;
                            Self::sync_attempt(&mut tx, &call_id, "failed", Some(&body)).await?;
                            tx.commit().await?;
                            self.wake();
                            return Err(error);
                        }
                    };
                    let snapshot: String = sqlx::query_scalar("SELECT snapshot FROM agent_snapshots WHERE node_instance_id=? AND run_id=?")
                        .bind(node_id).bind(run_id).fetch_one(&mut *tx).await?;
                    state = committed.take(&mut tx, node_id, &snapshot).await?;
                    let original_wire_id = exec.tool_call().id.to_string();
                    let AgentRunStep::CallTools { calls } = state.next_step().map_err(|_| {
                        Error::Conflict(
                            "agent checkpoint is not recoverable on tool completion".into(),
                        )
                    })?
                    else {
                        return Err(Error::Conflict(
                            "agent has no pending call on tool completion".into(),
                        ));
                    };
                    let exec = calls
                        .into_iter()
                        .find_map(|pending| match pending {
                            PendingToolCall::Execute(exec)
                                if exec.tool_call().id.to_string() == original_wire_id =>
                            {
                                Some(exec)
                            }
                            _ => None,
                        })
                        .ok_or_else(|| {
                            Error::Conflict("agent has no matching call on tool completion".into())
                        })?;
                    let model_text =
                        repeats::with_note(state.messages(), exec.tool_call(), model_text);
                    state
                        .answer(exec.answer(ToolResult::success(ToolOutput::text(model_text))))
                        .map_err(|e| Error::Internal(e.to_string()))?;
                    let changed = sqlx::query("UPDATE calls SET status='completed',output=? WHERE id=? AND status='started' AND current_attempt_id=?")
                        .bind(encode(&output)?).bind(&call_id).bind(&tool_attempt).execute(&mut *tx).await?;
                    if changed.rows_affected() != 1 {
                        return Err(Error::Conflict("tool attempt has changed".into()));
                    }
                    let stored = committed.store(&mut tx, node_id, &state).await?;
                    sqlx::query("UPDATE agent_snapshots SET snapshot=? WHERE node_instance_id=?")
                        .bind(&stored)
                        .bind(node_id)
                        .execute(&mut *tx)
                        .await?;
                    Self::sync_attempt(&mut tx, &call_id, "completed", None).await?;
                    Self::save(
                        &mut tx,
                        &mut run,
                        crate::EventKind::ToolResult,
                        json!({"call_id":call_id,"output":output,"error":null}),
                    )
                    .await?;
                    #[cfg(all(feature = "code-mode", feature = "test-hooks"))]
                    if tool.execution == crate::registry::ToolExecution::CodeMode {
                        crate::code_mode::test_barrier("outer_before_commit").await?;
                    }
                    tx.commit().await?;
                    committed.keep(stored, state);
                    #[cfg(all(feature = "code-mode", feature = "test-hooks"))]
                    if tool.execution == crate::registry::ToolExecution::CodeMode {
                        crate::code_mode::test_barrier("outer_committed").await?;
                    }
                    #[cfg(feature = "test-hooks")]
                    crate::runtime::test_commit_barrier().await?;
                    self.wake_run(&run);
                }
                AgentRunStep::Done(result) => {
                    let event = sqlx::query("SELECT data FROM events WHERE run_id=? AND json_extract(data,'$.type')=? AND (json_extract(data,'$.payload.node_instance_id')=? OR (?=1 AND json_extract(data,'$.payload.node_instance_id') IS NULL)) ORDER BY seq DESC LIMIT 1").bind(run_id).bind(crate::EventKind::StepFinish.as_str()).bind(node_id).bind(i64::from(run.target.kind == crate::TargetKind::Agent)).fetch_one(&self.inner.pool).await?;
                    let event: crate::Event = decode(event.get(0))?;
                    let final_attempt = event
                        .payload
                        .get("attempt_id")
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| Error::Internal("missing model attempt".into()))?
                        .to_owned();
                    let final_message_id = event
                        .payload
                        .get("message_id")
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| Error::Internal("missing message ID".into()))?
                        .to_owned();
                    let raw_output = result.output();
                    let output = if !has_final_output {
                        if let Some(schema) = agent
                            .structured_output
                            .as_ref()
                            .map(|output| &output.schema)
                        {
                            let value: serde_json::Value = serde_json::from_str(&raw_output)
                                .map_err(|_| {
                                    Error::Invalid("structured output is not valid JSON".into())
                                })?;
                            crate::schema::validate(schema, &value).map_err(|_| {
                                Error::Invalid("structured output does not match schema".into())
                            })?;
                            value
                        } else {
                            serde_json::Value::String(raw_output)
                        }
                    } else {
                        if raw_output.len() > 1024 * 1024 {
                            return Err(Error::Invalid("raw output exceeds size limit".into()));
                        }
                        let request = &verified_scope.request;
                        let context = crate::processors::ProcessorContext {
                            run_id: run_id.into(),
                            node_instance_id: node_id.into(),
                            stage: crate::processors::ProcessorStage::Output,
                            request_context: request.request_context.clone(),
                        };
                        let mut value = self.inner.registry.processors.process_bounded(
                            &context,
                            &agent.output_processors,
                            serde_json::Value::String(raw_output),
                            1024 * 1024,
                        )?;
                        if let Some(schema) = agent
                            .structured_output
                            .as_ref()
                            .map(|output| &output.schema)
                        {
                            if let serde_json::Value::String(text) = &value {
                                value = serde_json::from_str(text).map_err(|_| {
                                    Error::Invalid("structured output is not valid JSON".into())
                                })?;
                            }
                            crate::schema::validate(schema, &value).map_err(|_| {
                                Error::Invalid("structured output does not match schema".into())
                            })?;
                        }
                        value
                    };
                    let root = run.target.kind == crate::TargetKind::Agent;
                    if root {
                        run.status = RunStatus::Success;
                        run.finish_reason = Some(public_finish_reason(
                            result
                                .completion_calls
                                .last()
                                .and_then(|call| call.finish_reason.as_ref()),
                        ));
                        run.output = Some(output.clone());
                    }
                    let message = StoredMessage {
                        id: final_message_id,
                        thread_id: run.thread_id.clone(),
                        run_id: run.id.clone(),
                        role: "assistant".into(),
                        content: output.clone(),
                        created_at: now(),
                    };
                    let mut tx = self.begin_write().await?;
                    if root {
                        // Stored before the reply so later runs see what this one looked at.
                        activity::store_in_tx(&mut tx, &run, message.created_at.clone()).await?;
                        sqlx::query("INSERT INTO messages VALUES (?,?,?)")
                            .bind(&message.id)
                            .bind(&message.thread_id)
                            .bind(encode(&message)?)
                            .execute(&mut *tx)
                            .await?;
                    }
                    sqlx::query("UPDATE node_instances SET status=?,output=?,revision=revision+1,updated_at=? WHERE id=?")
                        .bind(encode(&crate::NodeStatus::Success)?).bind(encode(&output)?).bind(now()).bind(node_id).execute(&mut *tx).await?;
                    sqlx::query("UPDATE agent_snapshots SET snapshot=? WHERE node_instance_id=?")
                        .bind(committed.store(&mut tx, node_id, &state).await?)
                        .bind(node_id)
                        .execute(&mut *tx)
                        .await?;
                    let mut live_enqueued = false;
                    if root {
                        Self::save(
                            &mut tx,
                            &mut run,
                            crate::EventKind::TextEnd,
                            json!({"message":message,"attempt_id":final_attempt}),
                        )
                        .await?;
                        Self::save(
                            &mut tx,
                            &mut run,
                            crate::EventKind::RuzaRunStatus,
                            json!({"status":"success","output":output,"error":null}),
                        )
                        .await?;
                        crate::memory::finish_observation_memory(&mut tx, &run, memory.as_deref())
                            .await?;
                        if let Some(config) = self.inner.registry.conversation_compaction() {
                            crate::memory::compaction::enqueue_in_tx(&mut tx, &run, config).await?;
                        }
                        if let Some(config) = self.inner.registry.thread_titles() {
                            crate::memory::titles::enqueue_in_tx(&mut tx, &run, config).await?;
                        }
                        if let Some(live_cfg) = self.inner.registry.live_scoring() {
                            live_enqueued = crate::eval::enqueue_for_completed_run_in_tx(
                                &mut tx, &run, live_cfg,
                            )
                            .await?;
                        }
                    } else {
                        Self::save(
                            &mut tx,
                            &mut run,
                            crate::EventKind::WorkflowStepResult,
                            json!({"node_instance_id":node_id,"output":output}),
                        )
                        .await?;
                    }
                    tx.commit().await?;
                    self.wake();
                    if live_enqueued {
                        let _ = crate::eval::recover_live_scores(self).await;
                    }
                    return Ok(());
                }
            }
        }
    }
}

impl crate::Runtime {
    /// Rejection feedback shares the write transaction with approval decisions; lookup uses the persisted call map, not pending order.
    pub(crate) async fn decline_agent_call_in_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        run_id: &crate::RunId,
        node_id: &str,
        approval: &crate::Approval,
        reason: Option<&str>,
    ) -> Result<()> {
        use rig_agent::run::{AgentRunStep, PendingToolCall};
        use rig_core::tool::{ToolExecutionError, ToolResult};
        use sqlx::Row;
        let row = sqlx::query("SELECT s.snapshot,s.rig_version,m.rig_call_id FROM agent_snapshots s JOIN agent_call_map m ON m.node_instance_id=s.node_instance_id AND m.turn=s.turn AND m.run_id=s.run_id WHERE s.run_id=? AND s.node_instance_id=? AND m.call_id=?")
            .bind(run_id).bind(node_id).bind(&approval.call_id).fetch_optional(&mut **tx).await?
            .ok_or_else(|| Error::Conflict("approval call is not in current agent checkpoint".into()))?;
        if !reads_checkpoints_of(row.get(1)) {
            return Err(Error::Conflict(
                "incompatible agent checkpoint version".into(),
            ));
        }
        let mut state = read_agent_state(tx, node_id, row.get(0)).await?;
        let wire_id: String = row.get(2);
        let AgentRunStep::CallTools { calls } = state
            .next_step()
            .map_err(|_| Error::Conflict("agent checkpoint is not recoverable".into()))?
        else {
            return Err(Error::Conflict(
                "agent checkpoint has no pending tools".into(),
            ));
        };
        let exec = calls
            .into_iter()
            .find_map(|pending| match pending {
                PendingToolCall::Execute(exec) if exec.tool_call().id.to_string() == wire_id => {
                    Some(exec)
                }
                _ => None,
            })
            .ok_or_else(|| {
                Error::Conflict("agent checkpoint does not contain the specified tool call".into())
            })?;
        if exec.tool_call().function.name.as_str() != approval.tool_id
            || exec.tool_call().function.arguments_value() != approval.input
        {
            return Err(Error::Conflict(
                "approval arguments do not match agent checkpoint".into(),
            ));
        }
        state
            .answer(exec.answer(ToolResult::failed(ToolExecutionError::refused(
                reason.unwrap_or("user declined to execute this tool"),
            ))))
            .map_err(|_| {
                Error::Conflict("failed to record refusal feedback on agent checkpoint".into())
            })?;
        sqlx::query("UPDATE agent_snapshots SET snapshot=? WHERE run_id=? AND node_instance_id=?")
            .bind(store_agent_state(tx, node_id, &state).await?)
            .bind(run_id)
            .bind(node_id)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    /// Whether an unknown outcome in the run or a delegated run of this node decides the status, not
    /// only the call that is about to start.
    async fn other_work_matters(
        db: &mut sqlx::SqliteConnection,
        run_id: &crate::RunId,
        node_id: &str,
    ) -> Result<bool> {
        Ok(sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM calls WHERE run_id=? AND status='unknown') OR EXISTS(SELECT 1 FROM child_invocations WHERE parent_node_id=? AND applied=0)")
            .bind(run_id)
            .bind(node_id)
            .fetch_one(db)
            .await?)
    }

    pub(crate) async fn reconcile_agent_scope(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        run_id: &crate::RunId,
        node_id: &str,
    ) -> Result<()> {
        use sqlx::Row;
        let row = sqlx::query("SELECT status FROM node_instances WHERE id=? AND run_id=?")
            .bind(node_id)
            .bind(run_id)
            .fetch_optional(&mut **tx)
            .await?
            .ok_or_else(|| Error::Conflict("agent node does not exist".into()))?;
        let current: crate::NodeStatus = crate::runtime::decode(row.get(0))?;
        if current == crate::NodeStatus::Success {
            return Ok(());
        }
        let counts = sqlx::query("SELECT SUM(CASE WHEN status='unknown' THEN 1 ELSE 0 END),SUM(CASE WHEN status IN ('pending','script_waiting') THEN 1 ELSE 0 END),SUM(CASE WHEN status='started' THEN 1 ELSE 0 END),SUM(CASE WHEN status IN ('approved','script_ready') THEN 1 ELSE 0 END) FROM calls WHERE node_instance_id=?")
            .bind(node_id).fetch_one(&mut **tx).await?;
        let unknown: i64 = counts.get::<Option<i64>, _>(0).unwrap_or(0);
        let pending: i64 = counts.get::<Option<i64>, _>(1).unwrap_or(0);
        let started: i64 = counts.get::<Option<i64>, _>(2).unwrap_or(0);
        let approved: i64 = counts.get::<Option<i64>, _>(3).unwrap_or(0);
        let children = sqlx::query("SELECT SUM(CASE WHEN json_extract(data,'$.history_lost')=1 OR json_extract(data,'$.snapshot.status')='outcome_unknown' OR json_extract(data,'$.last_error')='integrity' THEN 1 ELSE 0 END),COUNT(*),SUM(CASE WHEN json_extract(data,'$.snapshot.status')='suspended' THEN 1 ELSE 0 END) FROM child_invocations WHERE parent_node_id=? AND origin_kind='agent_tool' AND applied=0")
            .bind(node_id).fetch_one(&mut **tx).await?;
        let child_unknown = children.get::<Option<i64>, _>(0).unwrap_or(0);
        let child_waiting: i64 = children.get(1);
        let child_manual = children.get::<Option<i64>, _>(2).unwrap_or(0);
        let active: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM agent_attempts WHERE node_instance_id=?")
                .bind(node_id)
                .fetch_one(&mut **tx)
                .await?;
        let stop = sqlx::query("SELECT stop_kind FROM run_controls WHERE run_id=?")
            .bind(run_id)
            .fetch_optional(&mut **tx)
            .await?;
        let status = if unknown > 0 || child_unknown > 0 {
            crate::NodeStatus::OutcomeUnknown
        } else if started > 0 || active > 0 {
            crate::NodeStatus::Running
        } else if child_waiting > 0 && stop.is_some() {
            crate::NodeStatus::Waiting
        } else if let Some(stop) = stop {
            match crate::runtime::decode::<crate::StopKind>(stop.get(0))? {
                crate::StopKind::Canceled => crate::NodeStatus::Canceled,
                crate::StopKind::Failed | crate::StopKind::Tripwire => crate::NodeStatus::Failed,
            }
        } else if approved > 0 {
            // When runnable calls exist, the Workflow must redispatch the Agent instead of being blocked by other pending approvals.
            crate::NodeStatus::Pending
        } else if pending > 0 || child_manual > 0 {
            crate::NodeStatus::Suspended
        } else if child_waiting > 0 {
            crate::NodeStatus::Waiting
        } else {
            crate::NodeStatus::Pending
        };
        if status != current {
            sqlx::query(
                "UPDATE node_instances SET status=?,revision=revision+1,updated_at=? WHERE id=?",
            )
            .bind(crate::runtime::encode(&status)?)
            .bind(crate::runtime::now())
            .bind(node_id)
            .execute(&mut **tx)
            .await?;
        }
        Ok(())
    }

    pub(crate) async fn resolve_agent(
        &self,
        run: &mut crate::Run,
        call_id: &crate::CallId,
        resolution: crate::Resolution,
        ending: bool,
    ) -> Result<bool> {
        use crate::runtime::encode;
        use rig_agent::run::{AgentRunStep, PendingToolCall};
        use rig_core::tool::{ToolOutput, ToolResult};
        use serde_json::json;
        use sqlx::Row;
        let row = sqlx::query(
            "SELECT tool_id,version,status,node_instance_id,kind FROM calls WHERE id=? AND run_id=?",
        )
        .bind(call_id)
        .bind(&run.id)
        .fetch_optional(&self.inner.pool)
        .await?
        .ok_or_else(|| Error::NotFound("call does not exist".into()))?;
        if CallKind::parse(row.get::<&str, _>(4))? != CallKind::Tool {
            return Err(Error::Conflict(
                "delegation call cannot be resumed as a regular tool".into(),
            ));
        }
        let tool_id: String = row.get(0);
        let version: String = row.get(1);
        let node_id: String = row
            .get::<Option<String>, _>(3)
            .ok_or_else(|| Error::Conflict("call is missing agent node".into()))?;
        if row.get::<String, _>(2) != "unknown" {
            return Err(Error::Conflict(
                "call state or definition version mismatch".into(),
            ));
        }
        let output = match resolution {
            crate::Resolution::Failed { error } => {
                let mut tx = self.begin_write().await?;
                sqlx::query("UPDATE calls SET status='failed' WHERE id=? AND status='unknown'")
                    .bind(call_id)
                    .execute(&mut *tx)
                    .await?;
                Self::sync_attempt(&mut tx, call_id, "failed", Some(&error)).await?;
                Self::save(
                    &mut tx,
                    run,
                    crate::EventKind::ToolResult,
                    json!({"call_id":call_id,"output":null,"error":error}),
                )
                .await?;
                let inserted = sqlx::query("INSERT OR IGNORE INTO run_controls(run_id,stop_kind,error,requested_at) VALUES (?,?,?,?)")
                    .bind(&run.id).bind(encode(&crate::StopKind::Failed)?).bind(encode(&error)?).bind(crate::runtime::now()).execute(&mut *tx).await?;
                if inserted.rows_affected() == 1 {
                    Self::save(
                        &mut tx,
                        run,
                        crate::EventKind::RuzaStopRequested,
                        json!({"kind":"failed","error":error}),
                    )
                    .await?;
                    crate::suspension::cancel_pending_raw(&mut tx, run).await?;
                }
                Self::reconcile_agent_scope(&mut tx, &run.id, &node_id).await?;
                let stopped = Self::reconcile_stop(&mut tx, run).await?;
                tx.commit().await?;
                self.wake();
                return Ok(stopped);
            }
            crate::Resolution::Completed { output } => output,
        };
        self.validate_resolved_output(&run.id, &tool_id, &version, ending, &output)
            .await?;
        let snapshot =
            sqlx::query("SELECT rig_version,snapshot,turn FROM agent_snapshots WHERE node_instance_id=? AND run_id=?")
                .bind(&node_id).bind(&run.id)
                .fetch_one(&self.inner.pool)
                .await?;
        if !reads_checkpoints_of(snapshot.get(0)) {
            return Err(Error::Conflict("incompatible Rig snapshot version".into()));
        }
        let mut state = read_agent_state(
            &mut *self.inner.pool.acquire().await?,
            &node_id,
            snapshot.get(1),
        )
        .await?;
        let turn: i64 = snapshot.get(2);
        let map = sqlx::query(
            "SELECT rig_call_id FROM agent_call_map WHERE node_instance_id=? AND turn=? AND call_id=?",
        )
        .bind(&node_id)
        .bind(turn)
        .bind(call_id)
        .fetch_one(&self.inner.pool)
        .await?;
        let wire_id: String = map.get(0);
        let AgentRunStep::CallTools { calls } = state
            .next_step()
            .map_err(|e| Error::Internal(e.to_string()))?
        else {
            return Err(Error::Conflict("snapshot has no pending tools".into()));
        };
        let exec = calls
            .into_iter()
            .find_map(|call| match call {
                PendingToolCall::Execute(exec) if exec.tool_call().id.to_string() == wire_id => {
                    Some(exec)
                }
                _ => None,
            })
            .ok_or_else(|| Error::Conflict("snapshot has no matching tool call".into()))?;
        state
            .answer(exec.answer(ToolResult::success(ToolOutput::text(
                crate::registry::model_text(&output)?,
            ))))
            .map_err(|e| Error::Internal(e.to_string()))?;
        let mut tx = self.begin_write().await?;
        sqlx::query("UPDATE calls SET status='completed',output=? WHERE id=? AND status='unknown'")
            .bind(encode(&output)?)
            .bind(call_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE agent_snapshots SET snapshot=? WHERE node_instance_id=?")
            .bind(store_agent_state(&mut tx, &node_id, &state).await?)
            .bind(&node_id)
            .execute(&mut *tx)
            .await?;
        Self::sync_attempt(&mut tx, call_id, "completed", None).await?;
        run.status = crate::RunStatus::Running;
        Self::save(
            &mut tx,
            run,
            crate::EventKind::ToolResult,
            json!({"call_id":call_id,"output":output,"error":null}),
        )
        .await?;
        Self::reconcile_agent_scope(&mut tx, &run.id, &node_id).await?;
        let stopped = Self::reconcile_stop(&mut tx, run).await?;
        tx.commit().await?;
        self.wake();
        Ok(stopped)
    }
}

#[cfg(test)]
mod tests {
    use super::checkpoint::{decode_text, encode_agent_state, transcript, upgrade_run_state};
    use super::*;
    use rig_agent::run::AgentRunStep;

    fn legacy_encode_checkpoint(checkpoint: &AgentCheckpoint) -> String {
        serde_json::to_string(&serde_json::json!({
            "format_version": 2, "state": checkpoint.state, "step": checkpoint.step
        }))
        .unwrap()
    }

    fn legacy_decode_checkpoint(value: &str) -> AgentCheckpoint {
        let value: serde_json::Value = serde_json::from_str(value).unwrap();
        AgentCheckpoint {
            state: serde_json::from_value(value.get("state").cloned().unwrap()).unwrap(),
            step: serde_json::from_value(value.get("step").cloned().unwrap_or_default()).unwrap(),
            guardrail: None,
            context: None,
            unreviewed_input: None,
        }
    }

    #[test]
    fn checkpoint_codec_preserves_version_rules_and_private_tool_blocks() {
        use rig_core::message::{
            AssistantContent, AssistantMessage, ToolCall, ToolFunction, ToolName,
        };
        use serde_json::json;
        let state = AgentRun::new("hello");
        for step in [
            json!(null),
            json!(42),
            json!(["unknown"]),
            json!({"unknown":"private"}),
        ] {
            let legacy = json!({"format_version":1,"state":state,"step":step});
            assert!(decode_text(&legacy.to_string()).unwrap().step.is_none());
        }
        let current = json!({"format_version":2,"state":state});
        assert!(decode_text(&current.to_string()).unwrap().step.is_none());
        for version in [
            json!(5),
            json!(-1),
            json!(2.5),
            json!("2"),
            json!(null),
            json!({}),
        ] {
            let invalid = json!({"format_version":version,"state":42,"step":42});
            assert!(
                matches!(decode_text(&invalid.to_string()), Err(Error::Conflict(message)) if message == "incompatible agent snapshot format")
            );
        }
        for value in ["null", "42", "[]", "[2,{}]"] {
            assert!(
                matches!(decode_text(value), Err(Error::Conflict(message)) if message == "incompatible agent snapshot format")
            );
        }
        assert!(
            matches!(decode_text(r#"{"format_version":2}"#), Err(Error::Conflict(message)) if message == "agent snapshot is missing state")
        );
        assert!(decode_text(r#"{"format_version":2,"state":null}"#).is_err());
        let call = AssistantContent::ToolCall(ToolCall::from_wire(
            "opaque-call",
            ToolFunction::new(
                ToolName::new("private-tool").unwrap(),
                json!({"private":{"argument":"original"}}),
            ),
        ));
        let request = EffectiveAgentRequest {
            instructions: "private-instructions".into(),
            messages: vec![Arc::new(Message::Assistant(AssistantMessage::new(vec![
                AssistantContent::text("body"),
                call,
            ])))],
        };
        let mut checkpoint = AgentCheckpoint {
            state,
            guardrail: None,
            context: None,
            unreviewed_input: None,
            step: Some(AgentStepCheckpoint {
                turn: 1,
                rig_message_count: 1,
                input: request.clone(),
                effective: Some(request),
            }),
        };
        let old = legacy_encode_checkpoint(&checkpoint);
        let new = encode_agent_state(&checkpoint).unwrap();
        for encoded in [&old, &new] {
            let restored = decode_text(encoded).unwrap();
            assert_eq!(
                serde_json::to_value(restored).unwrap(),
                serde_json::to_value(&checkpoint).unwrap()
            );
        }
        // Losing this field would skip the review.
        checkpoint.unreviewed_input = Some(json!("hello"));
        let restored = decode_text(&encode_agent_state(&checkpoint).unwrap()).unwrap();
        assert_eq!(restored.unreviewed_input, checkpoint.unreviewed_input);
    }

    #[test]
    #[ignore = "explicit release micro-benchmark only; not part of functional acceptance"]
    fn checkpoint_codec_release_benchmark() {
        use std::{hint::black_box, time::Instant};
        // Fail explicitly when misused in debug execution instead of letting ignored tests break normal builds.
        assert!(
            !std::hint::black_box(cfg!(debug_assertions)),
            "microbenchmarks must be run with --release"
        );
        for (payload_bytes, iterations) in [(64 * 1024, 100), (1024 * 1024, 20)] {
            let checkpoint = AgentCheckpoint::from(AgentRun::new("x".repeat(payload_bytes)));
            let encoded = encode_agent_state(&checkpoint).unwrap();
            let restored = decode_text(&encoded).unwrap();
            assert_eq!(
                serde_json::to_value(restored).unwrap(),
                serde_json::to_value(&checkpoint).unwrap()
            );
            for _ in 0..3 {
                black_box(legacy_decode_checkpoint(black_box(&encoded)));
                black_box(decode_text(black_box(&encoded)).unwrap());
                black_box(legacy_encode_checkpoint(black_box(&checkpoint)));
                black_box(encode_agent_state(black_box(&checkpoint)).unwrap());
            }
            for operation in ["encode", "decode"] {
                let mut old_samples = Vec::new();
                let mut new_samples = Vec::new();
                for sample in 0..5 {
                    for old in if sample % 2 == 0 {
                        [true, false]
                    } else {
                        [false, true]
                    } {
                        let started = Instant::now();
                        for _ in 0..iterations {
                            match (operation, old) {
                                ("encode", true) => {
                                    black_box(legacy_encode_checkpoint(black_box(&checkpoint)));
                                }
                                ("encode", false) => {
                                    black_box(encode_agent_state(black_box(&checkpoint)).unwrap());
                                }
                                (_, true) => {
                                    black_box(legacy_decode_checkpoint(black_box(&encoded)));
                                }
                                (_, false) => {
                                    black_box(decode_text(black_box(&encoded)).unwrap());
                                }
                            }
                        }
                        let elapsed_us =
                            started.elapsed().as_secs_f64() * 1_000_000.0 / f64::from(iterations);
                        if old {
                            old_samples.push(elapsed_us);
                        } else {
                            new_samples.push(elapsed_us);
                        }
                    }
                }
                old_samples.sort_by(f64::total_cmp);
                new_samples.sort_by(f64::total_cmp);
                println!(
                    "checkpoint_codec payload_bytes={payload_bytes} snapshot_bytes={} operation={operation} iterations={iterations} old_median_us={:.3} new_median_us={:.3} old_over_new={:.3}",
                    encoded.len(),
                    old_samples[2],
                    new_samples[2],
                    old_samples[2] / new_samples[2]
                );
            }
        }
    }

    async fn pending_stop_fixture() -> (tempfile::TempDir, crate::Runtime, crate::Run) {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = crate::Registry::new();
        registry
            .register_agent(AgentDefinition::new(
                "pending-stop",
                "1",
                AgentModel::TestPending,
            ))
            .unwrap();
        let runtime = crate::Runtime::open(dir.path().join("workspace.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(crate::StartRun::new(
                "pending-stop",
                thread.id,
                crate::Target::new(crate::TargetKind::Agent, "pending-stop"),
                serde_json::json!("hello"),
            ))
            .await
            .unwrap();
        wait_status(&runtime, &run.id, crate::RunStatus::Running).await;
        (dir, runtime, run)
    }

    async fn commit_stop_without_direct_token(runtime: &crate::Runtime, run_id: &crate::RunId) {
        let mut tx = runtime.write_tx().await.unwrap();
        tx.request_stop(
            run_id,
            &crate::StopIntent {
                kind: crate::StopKind::Canceled,
                error: None,
                requested_at: crate::runtime::now(),
            },
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }

    #[tokio::test]
    async fn stop_watch_observes_preexisting_and_racing_commits() {
        for stop_first in [true, false] {
            let (_dir, runtime, run) = pending_stop_fixture().await;
            if stop_first {
                commit_stop_without_direct_token(&runtime, &run.id).await;
                tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    runtime.wait_agent_stop(&run.id),
                )
                .await
                .unwrap()
                .unwrap();
            } else {
                let (stopped, ()) = tokio::join!(
                    tokio::time::timeout(
                        std::time::Duration::from_secs(5),
                        runtime.wait_agent_stop(&run.id)
                    ),
                    commit_stop_without_direct_token(&runtime, &run.id),
                );
                stopped.unwrap().unwrap();
            }
            wait_status(&runtime, &run.id, crate::RunStatus::Canceled).await;
            runtime
                .shutdown(std::time::Duration::from_secs(5))
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn stop_watch_ignores_unrelated_commits_and_observes_shutdown() {
        let (_dir, runtime, run) = pending_stop_fixture().await;
        let waiter = runtime.wait_agent_stop(&run.id);
        tokio::pin!(waiter);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut waiter)
                .await
                .is_err()
        );
        let unrelated = runtime.create_thread(None, None).await.unwrap();
        runtime
            .update_thread(&unrelated.id, Some("unrelated update".into()), None)
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut waiter)
                .await
                .is_err()
        );
        let (stopped, shutdown) = tokio::join!(
            tokio::time::timeout(std::time::Duration::from_secs(5), &mut waiter),
            runtime.shutdown(std::time::Duration::from_secs(5)),
        );
        stopped.unwrap().unwrap();
        shutdown.unwrap();
    }

    #[test]
    fn checkpoint_reads_v1_and_retains_v2_private_stage_state() {
        use serde_json::json;
        let legacy = json!({"format_version":1,"state":AgentRun::new("hello")});
        let mut checkpoint = decode_text(&legacy.to_string()).unwrap();
        assert!(checkpoint.step.is_none());
        let input = EffectiveAgentRequest {
            instructions: "private-instructions".into(),
            messages: vec![Arc::new(Message::user("persisted"))],
        };
        checkpoint.step = Some(AgentStepCheckpoint {
            turn: 1,
            rig_message_count: 1,
            input: input.clone(),
            effective: Some(EffectiveAgentRequest {
                instructions: "request-only".into(),
                messages: vec![Arc::new(Message::user("ephemeral"))],
            }),
        });
        let saved = encode_agent_state(&checkpoint).unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&saved).unwrap()["format_version"],
            4
        );
        let reopened = decode_text(&saved).unwrap();
        let step = reopened.step.unwrap();
        assert_eq!(step.turn, 1);
        assert_eq!(step.rig_message_count, 1);
        assert_eq!(step.input.instructions, "private-instructions");
        assert_eq!(step.input.messages, input.messages);
        assert_eq!(step.effective.unwrap().instructions, "request-only");
    }

    #[tokio::test]
    async fn the_driver_adds_messages_without_reading_the_stored_ones() {
        let db = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        for sql in [
            "CREATE TABLE agent_snapshots(node_instance_id TEXT PRIMARY KEY)",
            "INSERT INTO agent_snapshots VALUES ('node')",
            super::checkpoint::AGENT_MESSAGES_V25_DDL,
        ] {
            sqlx::query(sql).execute(&db).await.unwrap();
        }
        let mut db = db.acquire().await.unwrap();
        let rows = async |db: &mut sqlx::SqliteConnection| -> Vec<(i64, String)> {
            sqlx::query_as("SELECT position,data FROM agent_messages ORDER BY position")
                .fetch_all(db)
                .await
                .unwrap()
        };
        let run = |own: &[Arc<Message>]| {
            let (prompt, history) = own.split_last().unwrap();
            AgentCheckpoint::from(AgentRun::new(prompt.clone()).with_history(history.to_vec()))
        };
        let said = ["one", "two", "three"].map(|text| Arc::new(Message::user(text)));
        let mut driver = CommittedState::default();
        driver
            .store(&mut db, "node", &run(&said[..2]))
            .await
            .unwrap();
        let first = rows(&mut db).await;
        assert_eq!(first.len(), 2);

        let longer = run(&said);
        let text = driver.store(&mut db, "node", &longer).await.unwrap();
        let second = rows(&mut db).await;
        assert_eq!(second[..2], first);
        assert_eq!(second.len(), 3);
        driver.keep(text.clone(), longer);
        let kept = driver.take(&mut db, "node", &text).await.unwrap();

        // Rewriting the last message is noticed, and so is a state that others have stored.
        let mut rewritten = said.clone();
        rewritten[2] = Arc::new(Message::user("changed"));
        let changed = run(&rewritten);
        let text = driver.store(&mut db, "node", &changed).await.unwrap();
        assert!(rows(&mut db).await[2].1.contains("changed"));
        store_agent_state(&mut db, "node", &kept).await.unwrap();
        driver.keep(text, changed);
        let other = store_agent_state(&mut db, "node", &kept).await.unwrap();
        let read = driver
            .take(&mut db, "node", &format!("{other} "))
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(&read).unwrap(),
            serde_json::to_value(&kept).unwrap()
        );
        driver.store(&mut db, "node", &read).await.unwrap();
        assert!(rows(&mut db).await[2].1.contains("three"));
    }

    #[test]
    fn a_checkpoint_stores_each_message_once() {
        let history = vec![
            Arc::new(Message::user("earlier-question")),
            Arc::new(Message::assistant("earlier-answer")),
        ];
        let state = AgentRun::new("current-question").with_history(history);
        let said = transcript(&state).cloned().collect::<Vec<_>>();
        let input = EffectiveAgentRequest {
            instructions: "private-instructions".into(),
            messages: said.clone(),
        };
        // Trimmed: the first message left out, the second rewritten.
        let effective = EffectiveAgentRequest {
            instructions: input.instructions.clone(),
            messages: vec![Arc::new(Message::assistant("shortened")), said[2].clone()],
        };
        let mut checkpoint = AgentCheckpoint::from(state);
        checkpoint.step = Some(AgentStepCheckpoint {
            turn: 1,
            rig_message_count: 3,
            input,
            effective: Some(effective),
        });
        let stored = encode_agent_state(&checkpoint).unwrap();
        for text in [
            "earlier-question",
            "earlier-answer",
            "current-question",
            "shortened",
            "private-instructions",
        ] {
            assert_eq!(stored.matches(text).count(), 1, "{text}");
        }
        let restored = decode_text(&stored).unwrap();
        assert_eq!(
            serde_json::to_value(&restored).unwrap(),
            serde_json::to_value(&checkpoint).unwrap()
        );
        // Messages stay shared after a restart, so the next checkpoint is as small.
        assert_eq!(encode_agent_state(&restored).unwrap(), stored);

        let mut broken: serde_json::Value = serde_json::from_str(&stored).unwrap();
        broken["step"]["input"]["messages"][0] = serde_json::json!([99, 1]);
        assert!(matches!(
            decode_text(&broken.to_string()),
            Err(Error::Conflict(message)) if message.contains("missing message")
        ));
    }

    #[test]
    fn blank_lines_before_a_call_are_not_kept() {
        use rig_core::message::{AssistantContent, ToolCall, ToolFunction, ToolName};
        let text = AssistantContent::text;
        let call = AssistantContent::ToolCall(ToolCall::from_wire(
            "call".to_owned(),
            ToolFunction::new(ToolName::new("read").unwrap(), serde_json::json!({})),
        ));
        let mut choice = vec![text("\n\n"), text("  Let me look.\n\n\n"), call.clone()];
        drop_blank_ends(&mut choice);
        assert_eq!(choice, [text("  Let me look."), call]);
        // An answer is what the person gets, so it stays as it is.
        let mut choice = vec![text("Done.\n")];
        drop_blank_ends(&mut choice);
        assert_eq!(choice, [text("Done.\n")]);
    }

    #[test]
    fn editable_projection_keeps_private_original_blocks_and_metadata() {
        use crate::processors::ProcessorContent;
        use rig_core::message::{
            AssistantContent, AssistantMessage, ToolCall, ToolFunction, ToolName,
        };
        let call = AssistantContent::ToolCall(ToolCall::from_wire(
            "private-call",
            ToolFunction::new(
                ToolName::new("private-tool").unwrap(),
                serde_json::json!({"private":"argument"}),
            ),
        ));
        let request = EffectiveAgentRequest {
            instructions: "instructions".into(),
            messages: vec![Arc::new(Message::Assistant(AssistantMessage::new(vec![
                AssistantContent::text("original"),
                call.clone(),
            ])))],
        };
        let mut projected = request.project();
        let public = serde_json::to_string(&projected).unwrap();
        assert!(!public.contains("private-call"));
        assert!(!public.contains("private-tool"));
        assert!(!public.contains("argument"));
        projected.messages[0].content[0] = ProcessorContent::Text {
            text: "edited".into(),
        };
        let merged = request.merge(projected.clone()).unwrap();
        let Message::Assistant(assistant) = &*merged.messages[0] else {
            panic!("role must be preserved");
        };
        assert_eq!(assistant.content[1], call);
        assert_eq!(assistant.content[0], AssistantContent::text("edited"));
        projected.messages[0].content[1] = ProcessorContent::Preserved {
            id: "forged".into(),
        };
        assert!(request.merge(projected).is_err());
    }

    #[tokio::test]
    async fn model_wait_observes_timeout_and_shutdown() {
        let token = tokio_util::sync::CancellationToken::new();
        let timed = wait_model(
            &token,
            std::time::Duration::from_millis(1),
            std::future::pending::<Result<()>>(),
        )
        .await;
        assert!(matches!(
            timed,
            Some(Err(Error::Provider {
                code: crate::ErrorCode::ProviderTimeout,
                ..
            }))
        ));
        token.cancel();
        let stopped = wait_model(
            &token,
            std::time::Duration::from_secs(1),
            std::future::pending::<Result<()>>(),
        )
        .await;
        assert!(stopped.is_none());
    }

    #[test]
    fn retry_waits_follow_the_provider_and_stay_bounded() {
        use std::time::Duration;
        let now = chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
            .unwrap()
            .to_utc();
        assert_eq!(parse_retry_after(" 7 ", now), Some(Duration::from_secs(7)));
        assert_eq!(
            parse_retry_after("Thu, 01 Jan 2026 00:00:30 GMT", now),
            Some(Duration::from_secs(30))
        );
        assert_eq!(
            parse_retry_after("Wed, 31 Dec 2025 23:59:00 GMT", now),
            Some(Duration::ZERO)
        );
        assert_eq!(parse_retry_after("soon", now), None);

        let within = |wait: Option<Duration>, base: u64| {
            let wait = wait.unwrap();
            wait >= Duration::from_secs(base) && wait <= Duration::from_secs(base).mul_f64(1.25)
        };
        for (retry, base) in [(0, 1), (1, 2), (2, 4), (5, 32), (19, 32)] {
            assert!(within(retry_wait(ModelRetry::Backoff, retry), base));
        }
        let after = |seconds| ModelRetry::After(Duration::from_secs(seconds));
        assert!(within(retry_wait(after(60), 0), 60));
        assert_eq!(retry_wait(after(0), 0), Some(Duration::ZERO));
        assert_eq!(retry_wait(after(61), 0), None);
        assert_eq!(retry_wait(ModelRetry::Never, 0), None);
    }

    #[test]
    fn model_source_metadata_does_not_expose_credentials() {
        let model = AgentModel::router_with_key("minimax-cn/model", "sensitive-key");
        assert_eq!(model.provider_model(), ("minimax-cn", "model"));
        // The pre-rename snapshot format must stay unchanged so stored definitions are not seen as changed.
        assert_eq!(
            agent_model_snapshot(&model),
            serde_json::json!({"provider":"minimax","model":"model","region":"China"})
        );
        assert!(
            !agent_model_snapshot(&model)
                .to_string()
                .contains("sensitive-key")
        );
    }

    #[test]
    fn agent_starts_with_rig_state_for_both_providers() {
        for model in [
            AgentModel::router_with_key("openai/test-openai", "secret"),
            AgentModel::router_with_key("anthropic/test-anthropic", "secret"),
        ] {
            let agent = AgentDefinition {
                id: "test".into(),
                version: "1".into(),
                model,
                instructions: "help".into(),
                tools: vec![],
                delegates: vec![],
                delegate_descriptions: Default::default(),
                max_steps: 3,
                model_settings: crate::ModelSettings::default(),
                structured_output: None,
                ruza_max_output_retries: 0,
                max_processor_retries: 0,
                input_processors: vec![],
                output_processors: vec![],
                max_concurrent_tools: 8,
                tool_result_processors: vec![],
                llm_response_processors: vec![],
                context_budget: None,
                response_cache: None,
                fallback_models: Vec::new(),
                tool_search: None,
            };
            let mut run = agent.start("hello", false);
            let serialized = serde_json::to_string(&run).unwrap();
            assert!(!serialized.contains("secret"));
            run = serde_json::from_str(&serialized).unwrap();
            assert!(matches!(
                run.next_step().unwrap(),
                AgentRunStep::CallModel { turn: 1, .. }
            ));
        }
    }
    #[derive(Clone)]
    struct SseReplay {
        bytes: Vec<u8>,
    }
    impl<W> rig_core::driver::Transport<W> for SseReplay
    where
        W: rig_core::wire::Wire<
                Payload = rig_core::wire::Encoded,
                Frame = rig_core::wire::WireFrame,
            >,
    {
        fn send(
            &self,
            payload: rig_core::wire::Encoded,
            _: rig_core::driver::Exchange,
        ) -> rig_core::driver::Opening<rig_core::wire::WireFrame> {
            let mut framer = payload.framing.framer().unwrap();
            let mut frames = Vec::new();
            for byte in &self.bytes {
                frames.extend(
                    framer
                        .push(std::slice::from_ref(byte))
                        .map(|frame| frame.unwrap()),
                );
            }
            frames.extend(framer.finish());
            rig_core::driver::Opening::ready(rig_core::driver::Opened::new(futures::stream::iter(
                frames.into_iter().map(Ok),
            )))
        }
    }
    fn sse(events: &[serde_json::Value]) -> Vec<u8> {
        events
            .iter()
            .map(|event| format!("data: {event}\n\n"))
            .collect::<String>()
            .into_bytes()
    }
    fn stream_prepared() -> (rig_agent::run::PreparedRequest, CompletionRequest) {
        let tool = Arc::new(ToolDefinition::new(
            rig_core::message::ToolName::new("add").unwrap(),
            "add",
            serde_json::json!({"type":"object","properties":{"x":{"type":"integer"}}}),
        ));
        let prepared = prepare_request(
            &RunSpec::new(),
            &Default::default(),
            "hello",
            &[],
            vec![tool],
            None,
            None,
        )
        .unwrap();
        let request = prepared.request.clone();
        (prepared, request)
    }
    fn anthropic_events() -> Vec<serde_json::Value> {
        use serde_json::json;
        vec![
            json!({"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","model":"claude-sonnet-4-6","content":[],"usage":{"input_tokens":3,"output_tokens":1}}}),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"你"}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"好"}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"toolu_1","name":"add","input":{}}}),
            json!({"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"x\":"}}),
            json!({"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"1}"}}),
            json!({"type":"content_block_stop","index":1}),
            json!({"type":"content_block_start","index":2,"content_block":{"type":"thinking","thinking":"","signature":""}}),
            json!({"type":"content_block_delta","index":2,"delta":{"type":"thinking_delta","thinking":"plan"}}),
            json!({"type":"content_block_delta","index":2,"delta":{"type":"signature_delta","signature":"sig_fixture"}}),
            json!({"type":"content_block_stop","index":2}),
            json!({"type":"message_delta","delta":{"stop_reason":"tool_use","stop_sequence":null},"usage":{"output_tokens":5}}),
            json!({"type":"message_stop"}),
        ]
    }
    #[derive(Clone)]
    struct ApprovalWireCapture {
        responses: Vec<Vec<u8>>,
        requests: Arc<std::sync::Mutex<Vec<serde_json::Value>>>,
    }
    impl<W> rig_core::driver::Transport<W> for ApprovalWireCapture
    where
        W: rig_core::wire::Wire<
                Payload = rig_core::wire::Encoded,
                Frame = rig_core::wire::WireFrame,
            >,
    {
        fn send(
            &self,
            payload: rig_core::wire::Encoded,
            _: rig_core::driver::Exchange,
        ) -> rig_core::driver::Opening<rig_core::wire::WireFrame> {
            let rig_core::wire::Body::Bytes(body) = payload.request.body() else {
                panic!("request must be JSON");
            };
            let mut requests = self.requests.lock().unwrap();
            let index = requests.len();
            requests.push(serde_json::from_slice(body).unwrap());
            let bytes = &self.responses[index];
            rig_core::driver::Opening::ready(rig_core::driver::Opened::new(futures::stream::iter(
                payload.framing.split(bytes).into_iter().map(Ok),
            )))
        }
    }

    #[tokio::test]
    async fn approval_batch_keeps_auto_work_running_until_effect_is_committed() {
        use serde_json::{Value, json};
        use std::sync::atomic::{AtomicUsize, Ordering};
        for approval_first in [false, true] {
            let entered = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            let effects = Arc::new(AtomicUsize::new(0));
            let (begun, permit, count) = (entered.clone(), release.clone(), effects.clone());
            let mut registry = crate::Registry::new();
            registry
                .register_async_tool::<Value, Value, _, _>(
                    "automatic",
                    "1",
                    false,
                    move |_, input| {
                        let (begun, permit, count) = (begun.clone(), permit.clone(), count.clone());
                        async move {
                            begun.notify_one();
                            permit.notified().await;
                            count.fetch_add(1, Ordering::SeqCst);
                            Ok(input)
                        }
                    },
                )
                .unwrap();
            registry
                .register_tool::<Value, Value, _>("guarded", "1", true, |_, value| Ok(value))
                .unwrap();
            let automatic = ScriptedTurn::tool_call("auto", "automatic", json!({}));
            let guarded = ScriptedTurn::tool_call("approval", "guarded", json!({}));
            let turn: ScriptedTurn = if approval_first {
                [guarded, automatic]
            } else {
                [automatic, guarded]
            }
            .into_iter()
            .collect();
            registry
                .register_agent(
                    AgentDefinition::new(
                        "batch",
                        "1",
                        AgentModel::Scripted {
                            turns: vec![turn, ScriptedTurn::text("done")],
                        },
                    )
                    .with_tools(["automatic", "guarded"]),
                )
                .unwrap();
            let dir = tempfile::tempdir().unwrap();
            let runtime = crate::Runtime::open(dir.path().join("workspace.sqlite"), registry)
                .await
                .unwrap();
            let thread = runtime.create_thread(None, None).await.unwrap();
            let request = crate::StartRun::new(
                "batch",
                thread.id,
                crate::Target {
                    kind: crate::TargetKind::Agent,
                    id: "batch".into(),
                    version: None,
                },
                json!("hello"),
            );
            let run = runtime.start(request.clone()).await.unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(3), entered.notified())
                .await
                .unwrap();
            let current = runtime.get_run(&run.id).await.unwrap();
            assert_eq!(current.status, crate::RunStatus::Running);
            assert_eq!(current.pending_approvals.len(), 1);
            assert_eq!(effects.load(Ordering::SeqCst), 0);
            let observer_runtime = runtime.clone();
            let mut observer =
                tokio::spawn(async move { observer_runtime.generate_agent(request).await });
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(30), &mut observer)
                    .await
                    .is_err()
            );
            release.notify_one();
            let boundary = tokio::time::timeout(std::time::Duration::from_secs(3), observer)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(boundary.status, crate::RunStatus::Suspended);
            assert_eq!(effects.load(Ordering::SeqCst), 1);
            let nodes = runtime.nodes(&run.id).await.unwrap();
            assert!(nodes.iter().any(|node| node.kind == crate::NodeKind::Agent
                && node.status == crate::NodeStatus::Suspended));
            runtime.cancel(&run.id).await.unwrap();
        }
    }

    #[tokio::test]
    async fn unordered_decline_rebases_running_tool_and_reaches_root_and_nested_model() {
        use serde_json::{Value, json};
        use std::sync::atomic::{AtomicUsize, Ordering};
        for (nested, finish_before_decline) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            let mut first = anthropic_events();
            first.truncate(9);
            first.extend([
                json!({"type":"content_block_start","index":2,"content_block":{"type":"tool_use","id":"toolu_2","name":"add","input":{}}}),
                json!({"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"{\"x\":2}"}}),
                json!({"type":"content_block_stop","index":2}),
                json!({"type":"message_delta","delta":{"stop_reason":"tool_use","stop_sequence":null},"usage":{"output_tokens":5}}),
                json!({"type":"message_stop"}),
            ]);
            let mut second = anthropic_events();
            second.truncate(5);
            second.extend([
                json!({"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":5}}),
                json!({"type":"message_stop"}),
            ]);
            let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
            let capture = ApprovalWireCapture {
                responses: vec![sse(&first), sse(&second)],
                requests: requests.clone(),
            };
            let wire = rig_core::providers::anthropic::AnthropicConfig::new("unused")
                .completion("claude-sonnet-4-6");
            let model = AgentModel::instance(
                "anthropic/claude-sonnet-4-6",
                LanguageModel::from_rig(rig_core::driver::Model::new(wire, capture)),
            );
            let entered = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            let count = Arc::new(AtomicUsize::new(0));
            let mut registry = crate::Registry::new();
            let (begun, permit, calls) = (entered.clone(), release.clone(), count.clone());
            registry
                .register_async_tool::<Value, Value, _, _>("add", "1", true, move |_, input| {
                    let (begun, permit, calls) = (begun.clone(), permit.clone(), calls.clone());
                    async move {
                        assert_eq!(input["x"], 1, "rejected second call must never execute");
                        calls.fetch_add(1, Ordering::SeqCst);
                        begun.notify_one();
                        permit.notified().await;
                        Ok(input)
                    }
                })
                .unwrap();
            registry
                .register_agent(AgentDefinition::new("guarded", "1", model).with_tools(["add"]))
                .unwrap();
            registry
                .register_workflow(crate::Workflow::new(
                    "flow",
                    "1",
                    crate::WorkflowNode::Agent {
                        id: "nested".into(),
                        agent_id: "guarded".into(),
                        version: "1".into(),
                    },
                ))
                .unwrap();
            let dir = tempfile::tempdir().unwrap();
            let runtime = crate::Runtime::open(dir.path().join("workspace.sqlite"), registry)
                .await
                .unwrap();
            let thread = runtime
                .create_thread(None, Some("approval-resource".into()))
                .await
                .unwrap();
            let request = crate::StartRun::new(
                "unordered-decline",
                thread.id.clone(),
                crate::Target {
                    kind: if nested {
                        crate::TargetKind::Workflow
                    } else {
                        crate::TargetKind::Agent
                    },
                    id: if nested {
                        "flow".into()
                    } else {
                        "guarded".into()
                    },
                    version: None,
                },
                json!("hello"),
            );
            let run = runtime.start(request.clone()).await.unwrap();
            wait_status(&runtime, &run.id, crate::RunStatus::Suspended).await;
            let pending = runtime.get_run(&run.id).await.unwrap().pending_approvals;
            assert_eq!(pending.len(), 2);
            assert_eq!(
                runtime
                    .list_suspended_runs(Some(&thread.id), Some("approval-resource"))
                    .await
                    .unwrap()
                    .len(),
                1
            );
            assert!(
                runtime
                    .list_suspended_runs(None, Some("other"))
                    .await
                    .unwrap()
                    .is_empty()
            );
            let allowed = pending.iter().find(|item| item.input["x"] == 1).unwrap();
            let denied = pending.iter().find(|item| item.input["x"] == 2).unwrap();
            runtime
                .approve_tool_call(&run.id, &allowed.call_id)
                .await
                .unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(3), entered.notified())
                .await
                .unwrap_or_else(|error| panic!("approved call did not execute: nested={nested}, finish_before_decline={finish_before_decline}: {error}"));
            let active_nodes = runtime.nodes(&run.id).await.unwrap();
            assert!(
                active_nodes
                    .iter()
                    .any(|node| node.kind == crate::NodeKind::Agent
                        && node.status == crate::NodeStatus::Running)
            );
            assert_eq!(
                runtime
                    .get_run(&run.id)
                    .await
                    .unwrap()
                    .pending_approvals
                    .len(),
                1
            );
            if finish_before_decline {
                release.notify_one();
                wait_status(&runtime, &run.id, crate::RunStatus::Suspended).await;
                let nodes = runtime.nodes(&run.id).await.unwrap();
                assert!(nodes.iter().any(|node| node.kind == crate::NodeKind::Agent
                    && node.status == crate::NodeStatus::Suspended));
                if !nested {
                    let boundary = tokio::time::timeout(
                        std::time::Duration::from_secs(3),
                        runtime.generate_agent(request.clone()),
                    )
                    .await
                    .unwrap()
                    .unwrap();
                    assert_eq!(boundary.status, crate::RunStatus::Suspended);
                }
            }
            let reason = Some("please use another approach".to_owned());
            let decision = runtime
                .decline_tool_call(&run.id, &denied.call_id, reason.clone())
                .await
                .unwrap();
            assert_eq!(decision.status, crate::ApprovalStatus::Rejected);
            assert_eq!(
                runtime
                    .decline_tool_call(&run.id, &denied.call_id, reason.clone())
                    .await
                    .unwrap(),
                decision
            );
            assert!(matches!(
                runtime
                    .decline_tool_call(&run.id, &denied.call_id, Some(String::new()))
                    .await,
                Err(Error::Conflict(_))
            ));
            assert!(matches!(
                runtime.approve_tool_call(&run.id, &denied.call_id).await,
                Err(Error::Conflict(_))
            ));
            release.notify_one();
            wait_status(&runtime, &run.id, crate::RunStatus::Success).await;
            assert_eq!(count.load(Ordering::SeqCst), 1);
            let requests = requests.lock().unwrap().clone();
            assert_eq!(requests.len(), 2);
            let blocks: Vec<&Value> = requests[1]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .flat_map(|message| message["content"].as_array().into_iter().flatten())
                .collect();
            let refused: Vec<_> = blocks
                .into_iter()
                .filter(|block| block["type"] == "tool_result" && block["tool_use_id"] == "toolu_2")
                .collect();
            assert_eq!(refused.len(), 1);
            assert_eq!(refused[0]["is_error"], true);
            assert!(
                refused[0]
                    .to_string()
                    .contains("please use another approach")
            );
            let events = runtime.events(&run.id, 0, 100).await.unwrap();
            assert_eq!(
                events
                    .events
                    .iter()
                    .filter(|event| event.event_type == "tool-output-denied")
                    .count(),
                1
            );
            assert!(
                runtime
                    .list_suspended_runs(Some(&thread.id), None)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
    }

    #[tokio::test]
    async fn anthropic_sse_assembles_utf8_and_tool_fragments() {
        let (prepared, request) = stream_prepared();
        let wire = rig_core::providers::anthropic::AnthropicConfig::new("unused")
            .completion("claude-sonnet-4-6");
        let model = rig_core::driver::Model::new(
            wire,
            SseReplay {
                bytes: sse(&anthropic_events()),
            },
        );
        let collected = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
        let output = collected.clone();
        let turn = consume_model_stream(
            model.stream(request).unwrap(),
            &prepared,
            false,
            move |text| {
                output.lock().unwrap().push_str(&text);
                async { Ok(()) }
            },
        )
        .await
        .unwrap();
        assert_eq!(&*collected.lock().unwrap(), "你好");
        assert!(
            serde_json::to_string(&turn)
                .unwrap()
                .contains("sig_fixture")
        );
        assert!(turn.choice.iter().any(|c| matches!(c, rig_core::message::AssistantContent::ToolCall(call) if call.function.arguments_value()==serde_json::json!({"x":1}))));
    }
    #[test]
    fn only_the_convertible_rig_run_format_is_upgraded() {
        use serde_json::json;
        // A state waiting on an invalid call is never saved, and other formats are unknown: both are
        // left as they are, so Rig refuses them instead of reading them wrongly.
        for untouched in [
            json!({"format":5,"state":{"ResolvingToolCalls":{"has_tool_calls":true}}}),
            json!({"format":4,"state":{"AwaitingAdvance":{"has_tool_calls":true}}}),
            json!({"format":7,"state":{"AwaitingAdvance":{"cut_off":[1]}}}),
            json!({"format":8,"state":"Failed"}),
            json!(null),
        ] {
            let mut state = untouched.clone();
            upgrade_run_state(&mut state);
            assert_eq!(state, untouched);
        }
        let mut state = json!({"format":5,"state":"Failed"});
        upgrade_run_state(&mut state);
        assert_eq!(state, json!({"format":7,"state":"Failed"}));
        assert!(reads_checkpoints_of("0.46.0") && reads_checkpoints_of(RIG_VERSION));
        assert!(!reads_checkpoints_of("0.45.0"));
    }
    #[tokio::test]
    async fn provider_finish_reason_preserves_stop_length_and_tool_calls() {
        use serde_json::json;
        for (stop, expected) in [
            ("end_turn", crate::FinishReason::Stop),
            ("max_tokens", crate::FinishReason::Length),
            ("tool_use", crate::FinishReason::ToolCalls),
        ] {
            let mut events = anthropic_events();
            if stop != "tool_use" {
                events.truncate(5);
                events.push(json!({"type":"message_delta","delta":{"stop_reason":stop,"stop_sequence":null},"usage":{"output_tokens":5}}));
                events.push(json!({"type":"message_stop"}));
            }
            let (prepared, request) = stream_prepared();
            let wire = rig_core::providers::anthropic::AnthropicConfig::new("unused")
                .completion("claude-sonnet-4-6");
            let model = rig_core::driver::Model::new(
                wire,
                SseReplay {
                    bytes: sse(&events),
                },
            );
            let turn = consume_model_stream(
                model.stream(request).unwrap(),
                &prepared,
                false,
                |_| async { Ok(()) },
            )
            .await
            .unwrap();
            assert_eq!(public_finish_reason(turn.finish_reason.as_ref()), expected);
            let mut state = AgentCheckpoint::from(AgentRun::new("hello"));
            state.next_step().unwrap();
            state.model_response(turn).unwrap();
            let reopened = decode_text(&encode_agent_state(&state).unwrap()).unwrap();
            assert_eq!(
                public_finish_reason(
                    reopened
                        .completion_calls()
                        .last()
                        .and_then(|call| call.finish_reason.as_ref())
                ),
                expected
            );
        }
        assert_eq!(public_finish_reason(None), crate::FinishReason::Unknown);
        assert_eq!(
            public_finish_reason(Some(&rig_core::completion::FinishReason::Other(
                "private-provider-reason".into()
            ))),
            crate::FinishReason::Unknown
        );
    }

    #[tokio::test]
    async fn final_wire_reason_is_shared_by_generate_events_and_reopen() {
        use serde_json::json;
        for (stop, expected) in [
            ("end_turn", crate::FinishReason::Stop),
            ("max_tokens", crate::FinishReason::Length),
        ] {
            let mut frames = anthropic_events();
            frames.truncate(5);
            frames.push(json!({"type":"message_delta","delta":{"stop_reason":stop,"stop_sequence":null},"usage":{"output_tokens":5}}));
            frames.push(json!({"type":"message_stop"}));
            let wire = rig_core::providers::anthropic::AnthropicConfig::new("unused")
                .completion("claude-sonnet-4-6");
            let model = AgentModel::instance(
                "anthropic/claude-sonnet-4-6",
                LanguageModel::from_rig(rig_core::driver::Model::new(
                    wire,
                    SseReplay {
                        bytes: sse(&frames),
                    },
                )),
            );
            let mut registry = crate::Registry::new();
            registry
                .register_agent(AgentDefinition::new("wire-reason", "1", model))
                .unwrap();
            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join("workspace.sqlite");
            let runtime = crate::Runtime::open(&db, registry.clone()).await.unwrap();
            let thread = runtime.create_thread(None, None).await.unwrap();
            let request = crate::StartRun::new(
                "wire-reason",
                thread.id,
                crate::Target {
                    kind: crate::TargetKind::Agent,
                    id: "wire-reason".into(),
                    version: None,
                },
                json!("hello"),
            );
            let run = runtime.generate_agent(request.clone()).await.unwrap();
            assert_eq!(run.status, crate::RunStatus::Success);
            assert_eq!(run.finish_reason, Some(expected.clone()));
            let events = runtime.events(&run.id, 0, 100).await.unwrap();
            let reason = serde_json::to_value(&expected).unwrap();
            assert!(
                events
                    .events
                    .iter()
                    .any(|event| event.event_type == "step-finish"
                        && event.payload["finish_reason"] == reason)
            );
            assert!(
                events
                    .events
                    .iter()
                    .any(|event| event.event_type == "ruza-run-status"
                        && event.payload["status"] == "success"
                        && event.payload["finish_reason"] == reason)
            );
            runtime
                .shutdown(std::time::Duration::from_secs(5))
                .await
                .unwrap();
            drop(runtime);
            crate::workspace_files::wait_for_release(&db).await;
            let runtime = crate::Runtime::open(&db, registry).await.unwrap();
            assert_eq!(runtime.get_run(&run.id).await.unwrap(), run);
            assert_eq!(runtime.start(request).await.unwrap(), run);
        }
    }

    #[tokio::test]
    async fn truncated_sse_discards_uncommitted_text() {
        let mut events = anthropic_events();
        events.truncate(4);
        let (prepared, request) = stream_prepared();
        let wire = rig_core::providers::anthropic::AnthropicConfig::new("unused")
            .completion("claude-sonnet-4-6");
        let model = rig_core::driver::Model::new(
            wire,
            SseReplay {
                bytes: sse(&events),
            },
        );
        let collected = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
        let output = collected.clone();
        let result = consume_model_stream(
            model.stream(request).unwrap(),
            &prepared,
            false,
            move |text| {
                output.lock().unwrap().push_str(&text);
                async { Ok(()) }
            },
        )
        .await;
        assert!(result.is_err());
        assert!(collected.lock().unwrap().is_empty());
    }
    #[tokio::test]
    async fn openai_sse_assembles_utf8_and_tool_fragments() {
        use serde_json::json;
        let msg = json!({"type":"message","id":"msg_1","role":"assistant","status":"completed","content":[{"type":"output_text","annotations":[],"logprobs":[],"text":"你好"}]});
        let call = json!({"type":"function_call","id":"fc_1","call_id":"call_1","name":"add","arguments":"{\"x\":1}","status":"completed"});
        let body = json!({"id":"resp_1","object":"response","created_at":0,"status":"completed","model":"gpt-5.2","output":[msg.clone(),call.clone()],"tools":[]});
        let events = vec![
            json!({"type":"response.output_item.added","output_index":0,"sequence_number":0,"item":{"type":"message","id":"msg_1","role":"assistant","status":"in_progress","content":[]}}),
            json!({"type":"response.output_text.delta","item_id":"msg_1","output_index":0,"content_index":0,"sequence_number":1,"delta":"你"}),
            json!({"type":"response.output_text.delta","item_id":"msg_1","output_index":0,"content_index":0,"sequence_number":2,"delta":"好"}),
            json!({"type":"response.output_item.done","output_index":0,"sequence_number":3,"item":msg}),
            json!({"type":"response.output_item.added","output_index":1,"sequence_number":4,"item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"add","arguments":"","status":"in_progress"}}),
            json!({"type":"response.function_call_arguments.delta","item_id":"fc_1","output_index":1,"content_index":0,"sequence_number":5,"delta":"{\"x\":"}),
            json!({"type":"response.function_call_arguments.delta","item_id":"fc_1","output_index":1,"content_index":0,"sequence_number":6,"delta":"1}"}),
            json!({"type":"response.output_item.done","output_index":1,"sequence_number":7,"item":call}),
            json!({"type":"response.completed","sequence_number":8,"response":body}),
        ];
        let (prepared, request) = stream_prepared();
        let wire = rig_core::providers::openai::responses_api::wire::Responses::new(
            rig_core::providers::openai::OpenAIConfig::new("unused"),
            "gpt-5.2",
        );
        let model = rig_core::driver::Model::new(
            wire,
            SseReplay {
                bytes: sse(&events),
            },
        );
        let collected = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
        let output = collected.clone();
        let turn = consume_model_stream(
            model.stream(request).unwrap(),
            &prepared,
            false,
            move |text| {
                output.lock().unwrap().push_str(&text);
                async { Ok(()) }
            },
        )
        .await
        .unwrap();
        assert_eq!(&*collected.lock().unwrap(), "你好");
        assert!(turn.choice.iter().any(|c| matches!(c, rig_core::message::AssistantContent::ToolCall(call) if call.function.arguments_value()==json!({"x":1}))));
    }
    #[tokio::test]
    async fn delta_rejects_old_attempt_after_resume() {
        use serde_json::json;
        let dir = tempfile::tempdir().unwrap();
        let runtime =
            crate::Runtime::open(dir.path().join("workspace.sqlite"), crate::Registry::new())
                .await
                .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let now = crate::runtime::now();
        let run = crate::Run {
            id: "run".into(),
            thread_id: thread.id.clone(),
            target: crate::Target {
                version: None,
                kind: crate::TargetKind::Agent,
                id: "agent".into(),
            },
            status: crate::RunStatus::Running,
            last_seq: 0,
            input: json!("hi"),
            output: None,
            error: None,
            pending_approvals: vec![],
            unknown_calls: vec![],
            finish_reason: None,
            suspended: vec![],
            suspend_payload: None,
            created_at: now.clone(),
            updated_at: now,
        };
        sqlx::query("INSERT INTO runs VALUES (?,?,?,?,?)")
            .bind(&run.id)
            .bind("request")
            .bind("{}")
            .bind(&run.thread_id)
            .bind(crate::runtime::encode(&run).unwrap())
            .execute(&runtime.inner.pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO agent_attempts (node_instance_id,run_id,attempt_id,message_id) VALUES ('node','run','old','message-old')")
            .execute(&runtime.inner.pool)
            .await
            .unwrap();
        runtime
            .persist_model_delta(&"run".into(), "node", "old", "message-old", "before")
            .await
            .unwrap();
        sqlx::query("UPDATE agent_attempts SET attempt_id='new', message_id='message-new' WHERE run_id='run'")
            .execute(&runtime.inner.pool)
            .await
            .unwrap();
        assert!(
            runtime
                .persist_model_delta(&"run".into(), "node", "old", "message-old", "late")
                .await
                .is_err()
        );
        assert!(
            runtime
                .persist_model_delta(&"run".into(), "node", "new", "message-old", "wrong message")
                .await
                .is_err()
        );
        runtime
            .persist_model_delta(&"run".into(), "node", "new", "message-new", "after")
            .await
            .unwrap();
        let page = runtime.events(&"run".into(), 0, 10).await.unwrap();
        assert_eq!(page.events.len(), 2);
        assert_eq!(page.events[0].payload["attempt_id"], "old");
        assert_eq!(page.events[1].payload["attempt_id"], "new");
        assert_eq!(page.events[1].payload["text"], "after");
    }
    #[derive(Clone)]
    struct SseStall {
        bytes: Vec<u8>,
    }
    impl<W> rig_core::driver::Transport<W> for SseStall
    where
        W: rig_core::wire::Wire<
                Payload = rig_core::wire::Encoded,
                Frame = rig_core::wire::WireFrame,
            >,
    {
        fn send(
            &self,
            payload: rig_core::wire::Encoded,
            _: rig_core::driver::Exchange,
        ) -> rig_core::driver::Opening<rig_core::wire::WireFrame> {
            let frames = payload.framing.split(&self.bytes);
            let stream =
                futures::stream::iter(frames.into_iter().map(Ok)).chain(futures::stream::pending());
            rig_core::driver::Opening::ready(rig_core::driver::Opened::new(stream))
        }
    }
    #[tokio::test]
    async fn timed_out_partial_stream_discards_uncommitted_tail() {
        let mut events = anthropic_events();
        events.truncate(4);
        let (prepared, request) = stream_prepared();
        let wire = rig_core::providers::anthropic::AnthropicConfig::new("unused")
            .completion("claude-sonnet-4-6");
        let model = rig_core::driver::Model::new(
            wire,
            SseStall {
                bytes: sse(&events),
            },
        );
        let collected = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
        let output = collected.clone();
        let token = tokio_util::sync::CancellationToken::new();
        let result = wait_model(
            &token,
            std::time::Duration::from_millis(5),
            consume_model_stream(
                model.stream(request).unwrap(),
                &prepared,
                false,
                move |text| {
                    output.lock().unwrap().push_str(&text);
                    async { Ok(()) }
                },
            ),
        )
        .await;
        assert!(matches!(
            result,
            Some(Err(Error::Provider {
                code: crate::ErrorCode::ProviderTimeout,
                ..
            }))
        ));
        assert!(collected.lock().unwrap().is_empty());
    }
    #[derive(Clone)]
    struct MiniMaxCapture {
        bytes: Vec<u8>,
        request: std::sync::Arc<std::sync::Mutex<Option<serde_json::Value>>>,
    }
    impl<W> rig_core::driver::Transport<W> for MiniMaxCapture
    where
        W: rig_core::wire::Wire<
                Payload = rig_core::wire::Encoded,
                Frame = rig_core::wire::WireFrame,
            >,
    {
        fn send(
            &self,
            payload: rig_core::wire::Encoded,
            _: rig_core::driver::Exchange,
        ) -> rig_core::driver::Opening<rig_core::wire::WireFrame> {
            assert_eq!(payload.request.uri().host(), Some("api.minimax.cn"));
            assert!(payload.request.uri().path().starts_with("/anthropic/"));
            let rig_core::wire::Body::Bytes(body) = payload.request.body() else {
                panic!("expected JSON body")
            };
            *self.request.lock().unwrap() = Some(serde_json::from_slice(body).unwrap());
            rig_core::driver::Opening::ready(rig_core::driver::Opened::new(futures::stream::iter(
                payload.framing.split(&self.bytes).into_iter().map(Ok),
            )))
        }
    }
    #[tokio::test]
    async fn minimax_china_wire_limits_tokens_and_streams() {
        let capture = MiniMaxCapture {
            bytes: sse(&anthropic_events()),
            request: std::sync::Arc::new(std::sync::Mutex::new(None)),
        };
        let wire = rig_core::providers::anthropic::AnthropicConfig::with_key(
            &rig_core::providers::anthropic::wire::MINIMAX,
            "unused",
        )
        .with_base_url(rig_core::providers::minimax::CHINA_ANTHROPIC_API_BASE_URL)
        .completion("MiniMax-M3");
        let model = rig_core::driver::Model::new(wire, capture.clone());
        let mut spec = RunSpec::new();
        spec.max_tokens = Some(512);
        let prepared = prepare_request(
            &spec,
            &Default::default(),
            "hello",
            &[],
            vec![Arc::new(ToolDefinition::new(
                rig_core::message::ToolName::new("add").unwrap(),
                "add",
                serde_json::json!({"type":"object"}),
            ))],
            None,
            None,
        )
        .unwrap();
        let request = prepared.request.clone();
        consume_model_stream(
            model.stream(request).unwrap(),
            &prepared,
            false,
            |_| async { Ok(()) },
        )
        .await
        .unwrap();
        let body = capture.request.lock().unwrap();
        let body = body.as_ref().unwrap();
        assert_eq!(body["model"], "MiniMax-M3");
        assert_eq!(body["max_tokens"], 512);
        assert_eq!(body["stream"], true);
    }
    #[tokio::test]
    async fn provider_error_body_is_never_stored_in_run_or_event() {
        use serde_json::json;
        let secret = "malicious-provider-secret-not-to-store";
        let error = safe_provider_error(rig_core::error::ProviderError::from_provider_body(
            format!("{{\"message\":\"{secret}\"}}"),
        ));
        let Error::Provider { code, message } = error else {
            panic!("expected safe classification")
        };
        let dir = tempfile::tempdir().unwrap();
        let runtime =
            crate::Runtime::open(dir.path().join("workspace.sqlite"), crate::Registry::new())
                .await
                .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let now = crate::runtime::now();
        let mut run = crate::Run {
            id: "safety-run".into(),
            thread_id: thread.id.clone(),
            target: crate::Target {
                version: None,
                kind: crate::TargetKind::Agent,
                id: "agent".into(),
            },
            status: crate::RunStatus::Running,
            last_seq: 0,
            input: json!("hi"),
            output: None,
            error: None,
            pending_approvals: vec![],
            unknown_calls: vec![],
            finish_reason: None,
            suspended: vec![],
            suspend_payload: None,
            created_at: now.clone(),
            updated_at: now,
        };
        sqlx::query("INSERT INTO runs VALUES (?,?,?,?,?)")
            .bind(&run.id)
            .bind("request")
            .bind("{}")
            .bind(&run.thread_id)
            .bind(crate::runtime::encode(&run).unwrap())
            .execute(&runtime.inner.pool)
            .await
            .unwrap();
        runtime.fail(&mut run, &code, message).await.unwrap();
        let run = runtime.get_run(&"safety-run".into()).await.unwrap();
        let events = runtime.events(&"safety-run".into(), 0, 10).await.unwrap();
        assert!(!serde_json::to_string(&run).unwrap().contains(secret));
        assert!(!serde_json::to_string(&events).unwrap().contains(secret));
        assert_eq!(run.error.unwrap().code, crate::ErrorCode::ProviderError);
    }
    #[test]
    fn provider_http_statuses_are_classified_without_body() {
        for (status, expected) in [
            ("400", "provider_error"),
            ("401", "provider_auth"),
            ("403", "provider_auth"),
            ("402", "provider_quota"),
            ("404", "provider_error"),
            ("429", "provider_rate_limit"),
            ("408", "provider_timeout"),
            ("500", "provider_error"),
        ] {
            let error = safe_provider_error(rig_core::error::ProviderError::from_http_response(
                status.parse().unwrap(),
                "secret-provider-body",
            ));
            assert!(matches!(&error, Error::Provider { code, .. } if code.as_str()==expected));
            assert!(!error.to_string().contains("secret-provider-body"));
        }
        let not_found = safe_provider_error(rig_core::error::ProviderError::from_http_response(
            404u16.try_into().unwrap(),
            "secret-404-body",
        ));
        assert!(not_found.to_string().contains("404"));
        assert!(!not_found.to_string().contains("secret-404-body"));
        let truncated = safe_provider_error(rig_core::error::ProviderError::Truncated);
        assert!(truncated.to_string().contains("stream ended"));
    }
    #[test]
    fn private_snapshots_become_bounded_documents_with_sources() {
        let memory = serde_json::json!([{"scope_kind":"thread","scope_id":"t1","revision":2,"content":"user memory"}]).to_string();
        let retrieval = serde_json::json!([{"reference":{"source_id":"doc","version":3,"chunk_index":0},"text":"retrieved snippet"}]).to_string();
        let docs = context_documents(Some(&memory), Some(&retrieval)).unwrap();
        assert_eq!(docs.len(), 2);
        assert_eq!(docs[0].text, "user memory");
        assert_eq!(docs[0].additional_props["revision"], "2");
        assert!(docs[1].additional_props["reference"].contains("doc"));
        assert!(context_documents(Some(&format!("[\"{}\"]", "x".repeat(17_000))), None).is_err());
        assert!(
            context_documents(Some("[]"), Some("[]"))
                .unwrap()
                .is_empty()
        );
    }
    async fn seed_claim(status: crate::RunStatus) -> (tempfile::TempDir, crate::Runtime) {
        let dir = tempfile::tempdir().unwrap();
        let runtime =
            crate::Runtime::open(dir.path().join("workspace.sqlite"), crate::Registry::new())
                .await
                .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let now = crate::runtime::now();
        let run = crate::Run {
            id: "scope-run".into(),
            thread_id: thread.id.clone(),
            target: crate::Target {
                kind: crate::TargetKind::Workflow,
                id: "flow".into(),
                version: Some("1".into()),
            },
            status,
            last_seq: 0,
            input: serde_json::json!("hi"),
            output: None,
            error: None,
            pending_approvals: vec![],
            unknown_calls: vec![],
            finish_reason: None,
            suspended: vec![],
            suspend_payload: None,
            created_at: now.clone(),
            updated_at: now.clone(),
        };
        sqlx::query("INSERT INTO runs VALUES (?,?,?,?,?)")
            .bind(&run.id)
            .bind("request")
            .bind("{}")
            .bind(&run.thread_id)
            .bind(crate::runtime::encode(&run).unwrap())
            .execute(&runtime.inner.pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO node_instances VALUES (?,?,?,?,?,?,0,?,NULL,NULL,?,?)")
            .bind("scope-node")
            .bind(&run.id)
            .bind("[\"root\",\"agent\"]")
            .bind("[]")
            .bind(crate::runtime::encode(&crate::NodeKind::Agent).unwrap())
            .bind(crate::runtime::encode(&crate::NodeStatus::Running).unwrap())
            .bind("null")
            .bind(&now)
            .bind(&now)
            .execute(&runtime.inner.pool)
            .await
            .unwrap();
        (dir, runtime)
    }
    async fn node_status(runtime: &crate::Runtime) -> crate::NodeStatus {
        let text: String =
            sqlx::query_scalar("SELECT status FROM node_instances WHERE id='scope-node'")
                .fetch_one(&runtime.inner.pool)
                .await
                .unwrap();
        crate::runtime::decode(&text).unwrap()
    }
    #[tokio::test]
    async fn prepoll_stop_releases_scope_before_parent_settles() {
        let (_dir, runtime) = seed_claim(crate::RunStatus::Running).await;
        sqlx::query("INSERT INTO run_controls VALUES (?,?,NULL,?)")
            .bind("scope-run")
            .bind(crate::runtime::encode(&crate::StopKind::Canceled).unwrap())
            .bind(crate::runtime::now())
            .execute(&runtime.inner.pool)
            .await
            .unwrap();
        runtime
            .drive_agent_scope(&"scope-run".into(), "scope-node")
            .await
            .unwrap();
        assert_eq!(node_status(&runtime).await, crate::NodeStatus::Canceled);
        assert_eq!(
            runtime.get_run(&"scope-run".into()).await.unwrap().status,
            crate::RunStatus::Canceled
        );
    }
    #[tokio::test]
    async fn parent_terminal_releases_prepoll_claim() {
        let (_dir, runtime) = seed_claim(crate::RunStatus::Canceled).await;
        runtime
            .drive_agent_scope(&"scope-run".into(), "scope-node")
            .await
            .unwrap();
        assert_eq!(node_status(&runtime).await, crate::NodeStatus::Canceled);
    }
    #[tokio::test]
    async fn sibling_unknown_releases_prepoll_claim_without_dispatch() {
        let (_dir, runtime) = seed_claim(crate::RunStatus::OutcomeUnknown).await;
        sqlx::query("INSERT INTO calls (id,run_id,step_index,tool_id,version,input,status) VALUES ('other','scope-run',0,'tool','1','{}','unknown')").execute(&runtime.inner.pool).await.unwrap();
        runtime
            .drive_agent_scope(&"scope-run".into(), "scope-node")
            .await
            .unwrap();
        assert_eq!(node_status(&runtime).await, crate::NodeStatus::Pending);
        assert_eq!(
            runtime.get_run(&"scope-run".into()).await.unwrap().status,
            crate::RunStatus::OutcomeUnknown
        );
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM agent_attempts WHERE run_id='scope-run'")
                .fetch_one(&runtime.inner.pool)
                .await
                .unwrap();
        assert_eq!(count, 0);
    }
    #[tokio::test]
    async fn cancelling_pending_model_clears_attempt_and_node_claim() {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = crate::Registry::new();
        registry
            .register_agent(AgentDefinition::new(
                "pending",
                "1",
                AgentModel::TestPending,
            ))
            .unwrap();
        let runtime = crate::Runtime::open(dir.path().join("workspace.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(crate::StartRun::new(
                "request",
                thread.id,
                crate::Target {
                    kind: crate::TargetKind::Agent,
                    id: "pending".into(),
                    version: None,
                },
                serde_json::json!("hi"),
            ))
            .await
            .unwrap();
        for _ in 0..5000 {
            let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM agent_attempts WHERE run_id=?")
                .bind(&run.id)
                .fetch_one(&runtime.inner.pool)
                .await
                .unwrap();
            if n == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM agent_attempts WHERE run_id=?")
            .bind(&run.id)
            .fetch_one(&runtime.inner.pool)
            .await
            .unwrap();
        assert_eq!(n, 1);
        runtime.cancel(&run.id).await.unwrap();
        for _ in 0..5000 {
            if runtime.get_run(&run.id).await.unwrap().status == crate::RunStatus::Canceled {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(
            runtime.get_run(&run.id).await.unwrap().status,
            crate::RunStatus::Canceled
        );
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM agent_attempts WHERE run_id=?")
            .bind(&run.id)
            .fetch_one(&runtime.inner.pool)
            .await
            .unwrap();
        assert_eq!(n, 0);
        let nodes = runtime.nodes(&run.id).await.unwrap();
        assert_eq!(nodes[0].status, crate::NodeStatus::Canceled);
    }
    fn text_turn(text: &str) -> ScriptedTurn {
        ScriptedTurn::text(text)
    }
    /// TestControlled only: this test model returns Rig turns directly.
    fn controlled_text_turn(text: &str) -> ModelTurn {
        ScriptedTurn::text(text)
            .into_model_turn(
                rig_agent::run::TurnPolicy::new(Default::default(), None, None).unwrap(),
            )
            .unwrap()
    }
    fn tool_turn() -> ScriptedTurn {
        ScriptedTurn::tool_call("same-id", "uncertain", serde_json::json!({}))
    }
    async fn wait_status(runtime: &crate::Runtime, id: &crate::RunId, wanted: crate::RunStatus) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if runtime.get_run(id).await.unwrap().status == wanted {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
    #[tokio::test]
    async fn sibling_unknown_preserves_inflight_model_and_resumes_without_reissue() {
        use serde_json::{Value, json};
        let dir = tempfile::tempdir().unwrap();
        let tool_gate = Arc::new(tokio::sync::Notify::new());
        let model_gate = Arc::new(tokio::sync::Notify::new());
        let mut registry = crate::Registry::new();
        let trigger = tool_gate.clone();
        registry
            .register_async_tool::<Value, Value, _, _>("uncertain", "1", false, move |_, _| {
                let trigger = trigger.clone();
                async move {
                    trigger.notified().await;
                    Err(crate::Error::Internal("unknown".into()))
                }
            })
            .unwrap();
        let mut a = AgentDefinition::new(
            "a",
            "1",
            AgentModel::Scripted {
                turns: vec![tool_turn(), text_turn("a done")],
            },
        );
        a.tools = vec!["uncertain".into()];
        let b = AgentDefinition::new(
            "b",
            "1",
            AgentModel::TestControlled {
                gate: model_gate.clone(),
                turn: Box::new(controlled_text_turn("b done")),
            },
        );
        registry.register_agent(a).unwrap();
        registry.register_agent(b).unwrap();
        registry
            .register_workflow(crate::Workflow::new(
                "flow",
                "1",
                crate::WorkflowNode::Parallel {
                    id: "parallel".into(),
                    branches: vec![
                        crate::WorkflowNode::Agent {
                            id: "one".into(),
                            agent_id: "a".into(),
                            version: "1".into(),
                        },
                        crate::WorkflowNode::Agent {
                            id: "two".into(),
                            agent_id: "b".into(),
                            version: "1".into(),
                        },
                    ],
                    max_concurrency: 2,
                },
            ))
            .unwrap();
        let runtime = crate::Runtime::open(dir.path().join("workspace.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(crate::StartRun::new(
                "parallel",
                thread.id,
                crate::Target {
                    kind: crate::TargetKind::Workflow,
                    id: "flow".into(),
                    version: None,
                },
                json!("hi"),
            ))
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let events = runtime.events(&run.id, 0, 100).await.unwrap();
                if events
                    .events
                    .iter()
                    .filter(|e| e.event_type == "step-start")
                    .count()
                    >= 2
                    && events.events.iter().any(|e| e.event_type == "tool-call")
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        tool_gate.notify_one();
        wait_status(&runtime, &run.id, crate::RunStatus::OutcomeUnknown).await;
        model_gate.notify_one();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let events = runtime.events(&run.id, 0, 100).await.unwrap();
                if events
                    .events
                    .iter()
                    .filter(|e| e.event_type == "step-finish")
                    .count()
                    >= 2
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            runtime.get_run(&run.id).await.unwrap().status,
            crate::RunStatus::OutcomeUnknown
        );
        let attempts: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM agent_attempts WHERE run_id=?")
                .bind(&run.id)
                .fetch_one(&runtime.inner.pool)
                .await
                .unwrap();
        assert_eq!(attempts, 0);
        let unknown: crate::CallId =
            sqlx::query_scalar("SELECT id FROM calls WHERE run_id=? AND status='unknown'")
                .bind(&run.id)
                .fetch_one(&runtime.inner.pool)
                .await
                .unwrap();
        runtime
            .resolve(
                &run.id,
                &unknown,
                crate::Resolution::Completed {
                    output: json!({"ok":true}),
                },
            )
            .await
            .unwrap();
        wait_status(&runtime, &run.id, crate::RunStatus::Success).await;
        let events = runtime.events(&run.id, 0, 100).await.unwrap();
        assert_eq!(
            events
                .events
                .iter()
                .filter(|e| e.event_type == "step-start")
                .count(),
            3
        );
    }
    #[tokio::test]
    async fn stale_scope_error_does_not_remove_new_owner_attempt_or_token() {
        let (_dir, runtime) = seed_claim(crate::RunStatus::Running).await;
        sqlx::query("INSERT INTO agent_attempts (node_instance_id,run_id,attempt_id,message_id) VALUES ('scope-node','scope-run','new-owner','new-message')").execute(&runtime.inner.pool).await.unwrap();
        let current = runtime.begin_model("model:scope-node");
        assert!(
            runtime
                .drive_agent_scope(&"scope-run".into(), "scope-node")
                .await
                .is_err()
        );
        let attempt: String = sqlx::query_scalar(
            "SELECT attempt_id FROM agent_attempts WHERE node_instance_id='scope-node'",
        )
        .fetch_one(&runtime.inner.pool)
        .await
        .unwrap();
        assert_eq!(attempt, "new-owner");
        assert_eq!(node_status(&runtime).await, crate::NodeStatus::Running);
        runtime.cancel_tool("model:scope-node");
        assert!(current.is_cancelled());
    }
    #[tokio::test]
    async fn model_error_stops_and_drains_parallel_pending_model() {
        use serde_json::json;
        let dir = tempfile::tempdir().unwrap();
        let failure = Arc::new(tokio::sync::Notify::new());
        let mut registry = crate::Registry::new();
        registry
            .register_agent(AgentDefinition::new(
                "error",
                "1",
                AgentModel::TestError {
                    gate: failure.clone(),
                },
            ))
            .unwrap();
        registry
            .register_agent(AgentDefinition::new(
                "pending",
                "1",
                AgentModel::TestPending,
            ))
            .unwrap();
        registry
            .register_workflow(crate::Workflow::new(
                "flow",
                "1",
                crate::WorkflowNode::Parallel {
                    id: "parallel".into(),
                    branches: vec![
                        crate::WorkflowNode::Agent {
                            id: "one".into(),
                            agent_id: "error".into(),
                            version: "1".into(),
                        },
                        crate::WorkflowNode::Agent {
                            id: "two".into(),
                            agent_id: "pending".into(),
                            version: "1".into(),
                        },
                    ],
                    max_concurrency: 2,
                },
            ))
            .unwrap();
        let runtime = crate::Runtime::open(dir.path().join("workspace.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(crate::StartRun::new(
                "parallel",
                thread.id,
                crate::Target {
                    kind: crate::TargetKind::Workflow,
                    id: "flow".into(),
                    version: None,
                },
                json!("hi"),
            ))
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let n: i64 =
                    sqlx::query_scalar("SELECT COUNT(*) FROM agent_attempts WHERE run_id=?")
                        .bind(&run.id)
                        .fetch_one(&runtime.inner.pool)
                        .await
                        .unwrap();
                if n == 2 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        failure.notify_one();
        wait_status(&runtime, &run.id, crate::RunStatus::Failed).await;
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM agent_attempts WHERE run_id=?")
            .bind(&run.id)
            .fetch_one(&runtime.inner.pool)
            .await
            .unwrap();
        assert_eq!(n, 0);
        let running: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM node_instances WHERE run_id=? AND kind=? AND status=?",
        )
        .bind(&run.id)
        .bind(crate::runtime::encode(&crate::NodeKind::Agent).unwrap())
        .bind(crate::runtime::encode(&crate::NodeStatus::Running).unwrap())
        .fetch_one(&runtime.inner.pool)
        .await
        .unwrap();
        assert_eq!(running, 0);
        let events = runtime.events(&run.id, 0, 100).await.unwrap();
        assert_eq!(
            events
                .events
                .iter()
                .filter(|event| event.event_type == "step-start")
                .count(),
            2
        );
        let node_ids: std::collections::HashSet<_> = events
            .events
            .iter()
            .filter(|event| event.event_type == "step-start")
            .map(|event| event.payload["node_instance_id"].as_str().unwrap())
            .collect();
        assert_eq!(node_ids.len(), 2);
    }
    #[tokio::test]
    async fn parallel_tool_panic_drains_model_and_preserves_unknown() {
        use serde_json::{Value, json};
        let dir = tempfile::tempdir().unwrap();
        let panic_gate = Arc::new(tokio::sync::Notify::new());
        let mut registry = crate::Registry::new();
        let trigger = panic_gate.clone();
        registry
            .register_async_tool::<Value, Value, _, _>("panic_tool", "1", false, move |_, _| {
                let trigger = trigger.clone();
                async move {
                    trigger.notified().await;
                    panic!("offline test tool crashed")
                }
            })
            .unwrap();
        registry
            .register_agent(AgentDefinition::new(
                "pending",
                "1",
                AgentModel::TestPending,
            ))
            .unwrap();
        registry
            .register_workflow(crate::Workflow::new(
                "flow",
                "1",
                crate::WorkflowNode::Parallel {
                    id: "parallel".into(),
                    branches: vec![
                        crate::WorkflowNode::tool("tool", "panic_tool"),
                        crate::WorkflowNode::Agent {
                            id: "model".into(),
                            agent_id: "pending".into(),
                            version: "1".into(),
                        },
                    ],
                    max_concurrency: 2,
                },
            ))
            .unwrap();
        let runtime = crate::Runtime::open(dir.path().join("workspace.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(crate::StartRun::new(
                "parallel",
                thread.id,
                crate::Target {
                    kind: crate::TargetKind::Workflow,
                    id: "flow".into(),
                    version: None,
                },
                json!({}),
            ))
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let events = runtime.events(&run.id, 0, 100).await.unwrap();
                if events.events.iter().any(|e| e.event_type == "step-start")
                    && events.events.iter().any(|e| e.event_type == "tool-call")
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        panic_gate.notify_one();
        wait_status(&runtime, &run.id, crate::RunStatus::OutcomeUnknown).await;
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let n: i64 =
                    sqlx::query_scalar("SELECT COUNT(*) FROM agent_attempts WHERE run_id=?")
                        .bind(&run.id)
                        .fetch_one(&runtime.inner.pool)
                        .await
                        .unwrap();
                if n == 0 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let running: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM node_instances WHERE run_id=? AND kind=? AND status=?",
        )
        .bind(&run.id)
        .bind(crate::runtime::encode(&crate::NodeKind::Agent).unwrap())
        .bind(crate::runtime::encode(&crate::NodeStatus::Running).unwrap())
        .fetch_one(&runtime.inner.pool)
        .await
        .unwrap();
        assert_eq!(running, 0);
        let call: crate::CallId =
            sqlx::query_scalar("SELECT id FROM calls WHERE run_id=? AND status='unknown'")
                .bind(&run.id)
                .fetch_one(&runtime.inner.pool)
                .await
                .unwrap();
        runtime
            .resolve(
                &run.id,
                &call,
                crate::Resolution::Failed {
                    error: crate::ErrorBody {
                        code: crate::ErrorCode::custom("manual"),
                        message: "manual confirmation failed".into(),
                    },
                },
            )
            .await
            .unwrap();
        wait_status(&runtime, &run.id, crate::RunStatus::Failed).await;
    }
    #[tokio::test]
    async fn root_model_error_finishes_root_node_failed() {
        let dir = tempfile::tempdir().unwrap();
        let failure = Arc::new(tokio::sync::Notify::new());
        let mut registry = crate::Registry::new();
        registry
            .register_agent(AgentDefinition::new(
                "error",
                "1",
                AgentModel::TestError {
                    gate: failure.clone(),
                },
            ))
            .unwrap();
        let runtime = crate::Runtime::open(dir.path().join("workspace.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(crate::StartRun::new(
                "root-error",
                thread.id,
                crate::Target {
                    kind: crate::TargetKind::Agent,
                    id: "error".into(),
                    version: None,
                },
                serde_json::json!("hi"),
            ))
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let n: i64 =
                    sqlx::query_scalar("SELECT COUNT(*) FROM agent_attempts WHERE run_id=?")
                        .bind(&run.id)
                        .fetch_one(&runtime.inner.pool)
                        .await
                        .unwrap();
                if n == 1 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        failure.notify_one();
        wait_status(&runtime, &run.id, crate::RunStatus::Failed).await;
        let nodes = runtime.nodes(&run.id).await.unwrap();
        assert_eq!(nodes[0].status, crate::NodeStatus::Failed);
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM agent_attempts WHERE run_id=?")
            .bind(&run.id)
            .fetch_one(&runtime.inner.pool)
            .await
            .unwrap();
        assert_eq!(n, 0);
    }
    #[tokio::test]
    async fn parallel_agents_same_wire_id_have_distinct_effects() {
        use serde_json::{Value, json};
        use std::sync::atomic::{AtomicUsize, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let effects = Arc::new(AtomicUsize::new(0));
        let count = effects.clone();
        let mut registry = crate::Registry::new();
        registry
            .register_tool::<Value, Value, _>("uncertain", "1", false, move |_, input| {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(input)
            })
            .unwrap();
        for id in ["a", "b"] {
            let mut agent = AgentDefinition::new(
                id,
                "1",
                AgentModel::Scripted {
                    turns: vec![tool_turn(), text_turn("done")],
                },
            );
            agent.tools = vec!["uncertain".into()];
            registry.register_agent(agent).unwrap();
        }
        registry
            .register_workflow(crate::Workflow::new(
                "flow",
                "1",
                crate::WorkflowNode::Parallel {
                    id: "parallel".into(),
                    branches: vec![
                        crate::WorkflowNode::Agent {
                            id: "one".into(),
                            agent_id: "a".into(),
                            version: "1".into(),
                        },
                        crate::WorkflowNode::Agent {
                            id: "two".into(),
                            agent_id: "b".into(),
                            version: "1".into(),
                        },
                    ],
                    max_concurrency: 2,
                },
            ))
            .unwrap();
        let runtime = crate::Runtime::open(dir.path().join("workspace.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(crate::StartRun::new(
                "same-wire",
                thread.id,
                crate::Target {
                    kind: crate::TargetKind::Workflow,
                    id: "flow".into(),
                    version: None,
                },
                json!({}),
            ))
            .await
            .unwrap();
        wait_status(&runtime, &run.id, crate::RunStatus::Success).await;
        assert_eq!(effects.load(Ordering::SeqCst), 2);
        let n:i64=sqlx::query_scalar("SELECT COUNT(DISTINCT call_id) FROM agent_call_map WHERE run_id=? AND rig_call_id='same-id'").bind(&run.id).fetch_one(&runtime.inner.pool).await.unwrap();
        assert_eq!(n, 2);
    }
    #[tokio::test]
    async fn cancelling_approval_with_sibling_model_drains_both() {
        use serde_json::{Value, json};
        use std::sync::atomic::{AtomicUsize, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let effects = Arc::new(AtomicUsize::new(0));
        let count = effects.clone();
        let mut registry = crate::Registry::new();
        registry
            .register_tool::<Value, Value, _>("uncertain", "1", true, move |_, input| {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(input)
            })
            .unwrap();
        let mut a = AgentDefinition::new(
            "a",
            "1",
            AgentModel::Scripted {
                turns: vec![tool_turn(), text_turn("done")],
            },
        );
        a.tools = vec!["uncertain".into()];
        registry.register_agent(a).unwrap();
        registry
            .register_agent(AgentDefinition::new("b", "1", AgentModel::TestPending))
            .unwrap();
        registry
            .register_workflow(crate::Workflow::new(
                "flow",
                "1",
                crate::WorkflowNode::Parallel {
                    id: "parallel".into(),
                    branches: vec![
                        crate::WorkflowNode::Agent {
                            id: "one".into(),
                            agent_id: "a".into(),
                            version: "1".into(),
                        },
                        crate::WorkflowNode::Agent {
                            id: "two".into(),
                            agent_id: "b".into(),
                            version: "1".into(),
                        },
                    ],
                    max_concurrency: 2,
                },
            ))
            .unwrap();
        let runtime = crate::Runtime::open(dir.path().join("workspace.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(crate::StartRun::new(
                "approval",
                thread.id,
                crate::Target {
                    kind: crate::TargetKind::Workflow,
                    id: "flow".into(),
                    version: None,
                },
                json!({}),
            ))
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let r = runtime.get_run(&run.id).await.unwrap();
                let n: i64 =
                    sqlx::query_scalar("SELECT COUNT(*) FROM agent_attempts WHERE run_id=?")
                        .bind(&run.id)
                        .fetch_one(&runtime.inner.pool)
                        .await
                        .unwrap();
                if !r.pending_approvals.is_empty() && n == 1 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        runtime.cancel(&run.id).await.unwrap();
        wait_status(&runtime, &run.id, crate::RunStatus::Canceled).await;
        assert_eq!(effects.load(Ordering::SeqCst), 0);
        assert!(
            runtime
                .get_run(&run.id)
                .await
                .unwrap()
                .pending_approvals
                .is_empty()
        );
        let active: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM agent_attempts WHERE run_id=?")
            .bind(&run.id)
            .fetch_one(&runtime.inner.pool)
            .await
            .unwrap();
        assert_eq!(active, 0);
        let running: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM node_instances WHERE run_id=? AND kind=? AND status=?",
        )
        .bind(&run.id)
        .bind(crate::runtime::encode(&crate::NodeKind::Agent).unwrap())
        .bind(crate::runtime::encode(&crate::NodeStatus::Running).unwrap())
        .fetch_one(&runtime.inner.pool)
        .await
        .unwrap();
        assert_eq!(running, 0);
    }
    #[tokio::test]
    async fn restart_releases_orphaned_prepoll_agent_claim() {
        let (dir, runtime) = seed_claim(crate::RunStatus::OutcomeUnknown).await;
        sqlx::query("INSERT INTO calls (id,run_id,step_index,tool_id,version,input,status) VALUES ('other','scope-run',0,'tool','1','{}','unknown')").execute(&runtime.inner.pool).await.unwrap();
        drop(runtime);
        crate::workspace_files::wait_for_release(&dir.path().join("workspace.sqlite")).await;
        let runtime =
            crate::Runtime::open(dir.path().join("workspace.sqlite"), crate::Registry::new())
                .await
                .unwrap();
        assert_eq!(node_status(&runtime).await, crate::NodeStatus::Pending);
        assert_eq!(
            runtime.get_run(&"scope-run".into()).await.unwrap().status,
            crate::RunStatus::OutcomeUnknown
        );
    }
    #[tokio::test]
    async fn root_agent_tool_panic_becomes_unknown_then_resumes_after_resolution() {
        use serde_json::{Value, json};
        use std::sync::atomic::{AtomicUsize, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let mut registry = crate::Registry::new();
        registry
            .register_async_tool::<Value, Value, _, _>("uncertain", "1", false, move |_, _| {
                let seen = seen.clone();
                async move {
                    seen.fetch_add(1, Ordering::SeqCst);
                    panic!("offline test tool crashed")
                }
            })
            .unwrap();
        let mut agent = AgentDefinition::new(
            "agent",
            "1",
            AgentModel::Scripted {
                turns: vec![tool_turn(), text_turn("done")],
            },
        );
        agent.tools = vec!["uncertain".into()];
        registry.register_agent(agent).unwrap();
        let runtime = crate::Runtime::open(dir.path().join("workspace.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(crate::StartRun::new(
                "root-panic",
                thread.id,
                crate::Target {
                    kind: crate::TargetKind::Agent,
                    id: "agent".into(),
                    version: None,
                },
                json!("hi"),
            ))
            .await
            .unwrap();
        wait_status(&runtime, &run.id, crate::RunStatus::OutcomeUnknown).await;
        let call: crate::CallId =
            sqlx::query_scalar("SELECT id FROM calls WHERE run_id=? AND status='unknown'")
                .bind(&run.id)
                .fetch_one(&runtime.inner.pool)
                .await
                .unwrap();
        runtime
            .resolve(
                &run.id,
                &call,
                crate::Resolution::Completed {
                    output: json!({"ok":true}),
                },
            )
            .await
            .unwrap();
        wait_status(&runtime, &run.id, crate::RunStatus::Success).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let events = runtime.events(&run.id, 0, 100).await.unwrap();
        assert_eq!(
            events
                .events
                .iter()
                .filter(|event| event.event_type == "step-start")
                .count(),
            2
        );
        let active: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM agent_attempts WHERE run_id=?")
            .bind(&run.id)
            .fetch_one(&runtime.inner.pool)
            .await
            .unwrap();
        assert_eq!(active, 0);
        assert!(!runtime.has_active_token(&call));
        let root_node = runtime
            .nodes(&run.id)
            .await
            .unwrap()
            .into_iter()
            .next()
            .unwrap();
        assert!(!runtime.has_active_token(&format!("model:{}", root_node.id)));
    }
    #[tokio::test]
    async fn published_agent_uses_frozen_tool_version_after_reopen() {
        use crate::config::{AgentConfig, ModelRef};
        use serde_json::{Value, json};
        use std::sync::atomic::{AtomicUsize, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("workspace.sqlite");
        let v1_calls = Arc::new(AtomicUsize::new(0));
        let v2_calls = Arc::new(AtomicUsize::new(0));
        let mut registry = crate::Registry::new();
        for (version, counter) in [("1", v1_calls.clone()), ("2", v2_calls.clone())] {
            registry
                .register_tool::<Value, Value, _>("uncertain", version, true, move |_, value| {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Ok(value)
                })
                .unwrap();
        }
        let model_ref = ModelRef {
            id: "offline".into(),
            version: "1".into(),
        };
        registry
            .register_model_source(
                model_ref.clone(),
                "offline",
                AgentModel::Scripted {
                    turns: vec![tool_turn(), text_turn("done")],
                },
            )
            .unwrap();
        let runtime = crate::Runtime::open(&db, registry.clone()).await.unwrap();
        let config = AgentConfig {
            delegates: vec![],
            model_ref,
            instructions: "v1".into(),
            tool_refs: vec![crate::DefinitionRef {
                kind: crate::DefinitionKind::Tool,
                id: "uncertain".into(),
                version: "1".into(),
            }],
            max_steps: 3,
            model_settings: crate::ModelSettings {
                max_output_tokens: 128,
                timeout: crate::ModelTimeoutSettings { step_ms: 10000 },
                temperature: None,
                top_p: None,
                ..Default::default()
            },
            structured_output: None,
            ruza_max_output_retries: 0,
            max_processor_retries: 0,
            input_processors: vec![],
            output_processors: vec![],
            tool_result_processors: vec![],
            llm_response_processors: vec![],
            context_budget: None,
            response_cache: None,
        };
        let draft = runtime
            .save_agent_draft("published", 0, config.clone())
            .await
            .unwrap();
        let first = runtime
            .publish_agent_config("published", draft.revision)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(crate::StartRun::new(
                "published-run",
                thread.id,
                crate::Target {
                    kind: crate::TargetKind::Agent,
                    id: "published".into(),
                    version: Some(first.version.clone()),
                },
                json!("hi"),
            ))
            .await
            .unwrap();
        wait_status(&runtime, &run.id, crate::RunStatus::Suspended).await;
        let approval = runtime.get_run(&run.id).await.unwrap().pending_approvals[0]
            .call_id
            .clone();
        let mut changed = config.clone();
        changed.instructions = "v2".into();
        changed.tool_refs[0].version = "2".into();
        let draft = runtime
            .save_agent_draft("published", draft.revision, changed)
            .await
            .unwrap();
        let second = runtime
            .publish_agent_config("published", draft.revision)
            .await
            .unwrap();
        assert_ne!(first.version, second.version);
        runtime
            .shutdown(std::time::Duration::from_secs(5))
            .await
            .unwrap();
        drop(runtime);
        crate::workspace_files::wait_for_release(&db).await;
        let runtime = crate::Runtime::open(&db, registry).await.unwrap();
        runtime.approve_tool_call(&run.id, &approval).await.unwrap();
        wait_status(&runtime, &run.id, crate::RunStatus::Success).await;
        assert_eq!(v1_calls.load(Ordering::SeqCst), 1);
        assert_eq!(v2_calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            runtime.get_run(&run.id).await.unwrap().target.version,
            Some(first.version)
        );
    }
    #[tokio::test]
    async fn rig_dynmodel_streams_through_runtime_without_second_loop() {
        use serde_json::json;
        let mut frames = anthropic_events();
        frames.truncate(5);
        frames.push(json!({"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":5}}));
        frames.push(json!({"type":"message_stop"}));
        let wire = rig_core::providers::anthropic::AnthropicConfig::new("private-test-key")
            .completion("claude-sonnet-4-6");
        let model = rig_core::driver::Model::new(
            wire,
            SseReplay {
                bytes: sse(&frames),
            },
        );
        let model = AgentModel::instance(
            "anthropic/claude-sonnet-4-6",
            LanguageModel::from_rig(model),
        );
        assert_eq!(model.provider_model(), ("anthropic", "claude-sonnet-4-6"));
        assert!(
            !agent_model_snapshot(&model)
                .to_string()
                .contains("private-test-key")
        );
        let dir = tempfile::tempdir().unwrap();
        let mut registry = crate::Registry::new();
        registry
            .register_agent(AgentDefinition::new("rig", "1", model))
            .unwrap();
        let runtime = crate::Runtime::open(dir.path().join("workspace.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(crate::StartRun::new(
                "rig-run",
                thread.id,
                crate::Target {
                    kind: crate::TargetKind::Agent,
                    id: "rig".into(),
                    version: None,
                },
                json!("hello"),
            ))
            .await
            .unwrap();
        wait_status(&runtime, &run.id, crate::RunStatus::Success).await;
        assert_eq!(
            runtime.get_run(&run.id).await.unwrap().output,
            Some(json!("你好"))
        );
        let events = runtime.events(&run.id, 0, 100).await.unwrap();
        let deltas: String = events
            .events
            .iter()
            .filter(|event| event.event_type == "text-delta")
            .map(|event| event.payload["text"].as_str().unwrap())
            .collect();
        assert_eq!(deltas, "你好");
        assert_eq!(
            events
                .events
                .iter()
                .filter(|event| event.event_type == "step-start")
                .count(),
            1
        );
    }
    #[tokio::test]
    async fn input_abort_is_durable_and_idempotent_across_reopen() {
        use serde_json::json;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("workspace.sqlite");
        let count = Arc::new(AtomicUsize::new(0));
        let observed = count.clone();
        let mut registry = crate::Registry::new();
        registry
            .processors_mut()
            .register("input-guard", "1", json!({}), move |_, _, _| {
                observed.fetch_add(1, Ordering::SeqCst);
                Err(crate::processors::abort())
            })
            .unwrap();
        registry
            .register_agent(
                AgentDefinition::new(
                    "guarded",
                    "1",
                    AgentModel::Scripted {
                        turns: vec![text_turn("must-not-run")],
                    },
                )
                .with_input_processors(vec![crate::processors::ProcessorRef::new(
                    "input-guard",
                    "1",
                    json!({}),
                )]),
            )
            .unwrap();
        let runtime = crate::Runtime::open(&db, registry.clone()).await.unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let request = crate::StartRun::new(
            "input-abort",
            thread.id,
            crate::Target {
                kind: crate::TargetKind::Agent,
                id: "guarded".into(),
                version: None,
            },
            json!("hello"),
        );
        let run = runtime.start(request.clone()).await.unwrap();
        assert_eq!(run.status, crate::RunStatus::Tripwire);
        assert_eq!(run.finish_reason, Some(crate::FinishReason::Tripwire));
        assert_eq!(
            run.error.as_ref().unwrap().code,
            crate::ErrorCode::ProcessorAborted
        );
        assert_eq!(runtime.start(request.clone()).await.unwrap().id, run.id);
        let nodes = runtime.nodes(&run.id).await.unwrap();
        assert_eq!(nodes.len(), 1);
        assert_eq!(nodes[0].status, crate::NodeStatus::Failed);
        let events = runtime.events(&run.id, 0, 100).await.unwrap();
        assert_eq!(events.events.len(), 2);
        assert_eq!(events.events[1].payload["status"], "tripwire");
        runtime
            .shutdown(std::time::Duration::from_secs(5))
            .await
            .unwrap();
        drop(runtime);
        crate::workspace_files::wait_for_release(&db).await;
        let runtime = crate::Runtime::open(&db, registry).await.unwrap();
        assert_eq!(runtime.start(request).await.unwrap(), run);
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn input_processor_checkpoint_survives_approval_reopen_without_reexecution() {
        use serde_json::{Value, json};
        use std::sync::atomic::{AtomicUsize, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("workspace.sqlite");
        let count = Arc::new(AtomicUsize::new(0));
        let observed = count.clone();
        let mut registry = crate::Registry::new();
        registry
            .processors_mut()
            .register(
                "input",
                "1",
                json!({"type":"object"}),
                move |context, value, _| {
                    observed.fetch_add(1, Ordering::SeqCst);
                    assert_eq!(context.stage, crate::processors::ProcessorStage::Input);
                    Ok(json!(format!(
                        "effective:{}:{}",
                        context.request_context["tenant"].as_str().unwrap(),
                        value.as_str().unwrap()
                    )))
                },
            )
            .unwrap();
        registry
            .register_tool::<Value, Value, _>("uncertain", "1", true, |_, value| Ok(value))
            .unwrap();
        let agent = AgentDefinition::new(
            "input-agent",
            "1",
            AgentModel::Scripted {
                turns: vec![tool_turn(), text_turn("done")],
            },
        )
        .with_tools(["uncertain"])
        .with_input_processors(vec![crate::processors::ProcessorRef::new(
            "input",
            "1",
            json!({}),
        )]);
        registry.register_agent(agent).unwrap();
        let runtime = crate::Runtime::open(&db, registry.clone()).await.unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let request = crate::StartRun::new(
            "input-test",
            thread.id,
            crate::Target {
                kind: crate::TargetKind::Agent,
                id: "input-agent".into(),
                version: None,
            },
            json!("original"),
        )
        .with_request_context(json!({"tenant":"private-context"}));
        let run = runtime.start(request).await.unwrap();
        wait_status(&runtime, &run.id, crate::RunStatus::Suspended).await;
        assert_eq!(
            runtime.get_run(&run.id).await.unwrap().input,
            json!("original")
        );
        let suspended = runtime.get_run(&run.id).await.unwrap();
        assert_eq!(
            suspended.finish_reason,
            Some(crate::FinishReason::Suspended)
        );
        assert_eq!(suspended.suspended, vec![vec!["root".to_owned()]]);
        assert_eq!(
            suspended
                .suspend_payload
                .as_ref()
                .unwrap()
                .suspensions
                .len(),
            1
        );
        let messages: Vec<String> = sqlx::query_scalar("SELECT data FROM agent_messages")
            .fetch_all(&runtime.inner.pool)
            .await
            .unwrap();
        assert!(
            messages
                .iter()
                .any(|message| message.contains("effective:private-context:original"))
        );
        let events = runtime.events(&run.id, 0, 100).await.unwrap();
        assert!(
            !serde_json::to_string(&events)
                .unwrap()
                .contains("private-context")
        );
        let approval = runtime.get_run(&run.id).await.unwrap().pending_approvals[0]
            .call_id
            .clone();
        runtime
            .shutdown(std::time::Duration::from_secs(5))
            .await
            .unwrap();
        drop(runtime);
        crate::workspace_files::wait_for_release(&db).await;
        let runtime = crate::Runtime::open(&db, registry).await.unwrap();
        runtime.approve_tool_call(&run.id, &approval).await.unwrap();
        wait_status(&runtime, &run.id, crate::RunStatus::Success).await;
        let completed = runtime.get_run(&run.id).await.unwrap();
        assert_eq!(completed.finish_reason, Some(crate::FinishReason::Unknown));
        assert!(completed.suspended.is_empty());
        assert!(completed.suspend_payload.is_none());
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }
    #[tokio::test]
    async fn output_processor_hides_raw_stream_and_precedes_schema_validation() {
        use serde_json::json;
        let mut frames = anthropic_events();
        frames.truncate(5);
        frames[2]["delta"]["text"] = json!("private-model-");
        frames[3]["delta"]["text"] = json!("output");
        frames.push(json!({"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":5}}));
        frames.push(json!({"type":"message_stop"}));
        let wire = rig_core::providers::anthropic::AnthropicConfig::new("unused")
            .completion("claude-sonnet-4-6");
        let model = AgentModel::instance(
            "anthropic/claude-sonnet-4-6",
            LanguageModel::from_rig(rig_core::driver::Model::new(
                wire,
                SseReplay {
                    bytes: sse(&frames),
                },
            )),
        );
        let mut registry = crate::Registry::new();
        registry
            .processors_mut()
            .register(
                "redact",
                "1",
                json!({"type":"object"}),
                |context, value, _| {
                    assert_eq!(context.stage, crate::processors::ProcessorStage::Output);
                    assert_eq!(context.request_context["tenant"], "private-context");
                    assert_eq!(value, json!("private-model-output"));
                    Ok(json!({"safe":"redacted"}))
                },
            )
            .unwrap();
        let mut agent =
            AgentDefinition::new("output-agent", "1", model).with_output_processors(vec![
                crate::processors::ProcessorRef::new("redact", "1", json!({})),
            ]);
        agent.structured_output = Some(crate::StructuredOutput {
            schema: json!({"type":"object","properties":{"safe":{"type":"string"}},"required":["safe"]}),
            strict: false,
        });
        registry.register_agent(agent).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let runtime = crate::Runtime::open(dir.path().join("workspace.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let request = crate::StartRun::new(
            "output-test",
            thread.id,
            crate::Target {
                kind: crate::TargetKind::Agent,
                id: "output-agent".into(),
                version: None,
            },
            json!("hello"),
        )
        .with_request_context(json!({"tenant":"private-context"}));
        let run = runtime.start(request).await.unwrap();
        wait_status(&runtime, &run.id, crate::RunStatus::Success).await;
        assert_eq!(
            runtime.get_run(&run.id).await.unwrap().output,
            Some(json!({"safe":"redacted"}))
        );
        let events = runtime.events(&run.id, 0, 100).await.unwrap();
        let public = serde_json::to_string(&events).unwrap();
        assert!(!public.contains("private-model-output"));
        assert!(!public.contains("private-context"));
        assert!(
            !events
                .events
                .iter()
                .any(|event| event.event_type == "text-delta")
        );
    }
    #[tokio::test]
    async fn output_guard_rejection_and_oversize_never_publish_raw_or_dispatch_tools() {
        use serde_json::{Value, json};
        use std::sync::atomic::{AtomicUsize, Ordering};
        for case in 0..4 {
            let dir = tempfile::tempdir().unwrap();
            let calls = Arc::new(AtomicUsize::new(0));
            let seen = calls.clone();
            let mut registry = crate::Registry::new();
            registry
                .register_tool::<Value, Value, _>("uncertain", "1", false, move |_, value| {
                    seen.fetch_add(1, Ordering::SeqCst);
                    Ok(value)
                })
                .unwrap();
            registry
                .processors_mut()
                .register("guard", "1", json!({"type":"object"}), move |_, _, _| {
                    if case == 2 {
                        panic!("processor panic fixture");
                    }
                    if case == 3 {
                        return Err(crate::processors::abort());
                    }
                    Err(Error::Invalid("private-processor-error".into()))
                })
                .unwrap();
            let mut frames = anthropic_events();
            frames.truncate(5);
            frames[2]["delta"]["text"] = if case == 1 {
                json!(format!("private-raw-{}", "x".repeat(1024 * 1024)))
            } else {
                json!("private-raw-content")
            };
            frames[3]["delta"]["text"] = json!("");
            frames.push(json!({"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":5}}));
            frames.push(json!({"type":"message_stop"}));
            let wire = rig_core::providers::anthropic::AnthropicConfig::new("unused")
                .completion("claude-sonnet-4-6");
            let model = AgentModel::instance(
                "anthropic/claude-sonnet-4-6",
                LanguageModel::from_rig(rig_core::driver::Model::new(
                    wire,
                    SseStall {
                        bytes: sse(&frames),
                    },
                )),
            );
            let agent = AgentDefinition::new("guarded", "1", model)
                .with_tools(["uncertain"])
                .with_output_processors(vec![crate::processors::ProcessorRef::new(
                    "guard",
                    "1",
                    json!({}),
                )]);
            registry.register_agent(agent).unwrap();
            let runtime = crate::Runtime::open(dir.path().join("workspace.sqlite"), registry)
                .await
                .unwrap();
            let thread = runtime.create_thread(None, None).await.unwrap();
            let request = crate::StartRun::new(
                "guard-test",
                thread.id,
                crate::Target {
                    kind: crate::TargetKind::Agent,
                    id: "guarded".into(),
                    version: None,
                },
                json!("hello"),
            );
            let run = runtime.start(request).await.unwrap();
            wait_status(
                &runtime,
                &run.id,
                if case == 3 {
                    crate::RunStatus::Tripwire
                } else {
                    crate::RunStatus::Failed
                },
            )
            .await;
            let failed = runtime.get_run(&run.id).await.unwrap();
            let events = runtime.events(&run.id, 0, 100).await.unwrap();
            let public = serde_json::to_string(&events).unwrap();
            assert!(!public.contains("private-raw"));
            assert!(!public.contains("private-processor-error"));
            assert!(!public.contains("processor panic fixture"));
            assert!(
                !serde_json::to_string(&failed)
                    .unwrap()
                    .contains("private-processor-error")
            );
            assert!(
                !events.events.iter().any(
                    |event| event.event_type == "text-delta" || event.event_type == "tool-call"
                )
            );
            assert_eq!(calls.load(Ordering::SeqCst), 0);
        }
    }
    #[tokio::test]
    async fn scripted_oversize_text_before_tool_cannot_bypass_output_guard() {
        use serde_json::{Value, json};
        use std::sync::atomic::{AtomicUsize, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let mut registry = crate::Registry::new();
        registry
            .register_tool::<Value, Value, _>("uncertain", "1", false, move |_, value| {
                seen.fetch_add(1, Ordering::SeqCst);
                Ok(value)
            })
            .unwrap();
        registry
            .register_processor("guard", "1", json!({}), |_, value, _| Ok(value))
            .unwrap();
        let mut first = tool_turn();
        first.text = Some(format!("private-raw-{}", "x".repeat(1024 * 1024)));
        let agent = AgentDefinition::new(
            "guarded",
            "1",
            AgentModel::Scripted {
                turns: vec![first, text_turn("short")],
            },
        )
        .with_tools(["uncertain"])
        .with_output_processors(vec![crate::processors::ProcessorRef::new(
            "guard",
            "1",
            json!(null),
        )]);
        registry.register_agent(agent).unwrap();
        let runtime = crate::Runtime::open(dir.path().join("workspace.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(crate::StartRun::new(
                "oversize-script",
                thread.id,
                crate::Target {
                    kind: crate::TargetKind::Agent,
                    id: "guarded".into(),
                    version: None,
                },
                json!("hello"),
            ))
            .await
            .unwrap();
        wait_status(&runtime, &run.id, crate::RunStatus::Failed).await;
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let events = runtime.events(&run.id, 0, 100).await.unwrap();
        let public = serde_json::to_string(&events).unwrap();
        assert!(!public.contains("private-raw"));
        assert!(
            !events
                .events
                .iter()
                .any(|event| event.event_type == "text-delta" || event.event_type == "tool-call")
        );
    }
}
