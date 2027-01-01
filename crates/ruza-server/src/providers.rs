//! Server-private configuration for real models; credentials never enter SDK configuration, events or responses.

use ruza::{
    AgentModel, DefinitionKind, DefinitionRef, ModelRouterConfig, Registry, Runtime,
    config::{AgentConfig, ModelRef},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt, io,
    path::{Path, PathBuf},
};

const MAX_CONFIG_BYTES: u64 = 4 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ProviderId {
    Openai,
    Anthropic,
    Minimax,
    MinimaxCn,
    Gemini,
    Deepseek,
    Openrouter,
    Ollama,
    Groq,
    Mistral,
    Xai,
    OpenaiCompatible,
}

impl ProviderId {
    pub const ALL: [Self; 12] = [
        Self::Openai,
        Self::Anthropic,
        Self::Minimax,
        Self::MinimaxCn,
        Self::Gemini,
        Self::Deepseek,
        Self::Openrouter,
        Self::Ollama,
        Self::Groq,
        Self::Mistral,
        Self::Xai,
        Self::OpenaiCompatible,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Openai => "openai",
            Self::Anthropic => "anthropic",
            Self::Minimax => "minimax",
            Self::MinimaxCn => "minimax-cn",
            Self::Gemini => "gemini",
            Self::Deepseek => "deepseek",
            Self::Openrouter => "openrouter",
            Self::Ollama => "ollama",
            Self::Groq => "groq",
            Self::Mistral => "mistral",
            Self::Xai => "xai",
            Self::OpenaiCompatible => "openai-compatible",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "openai" => Some(Self::Openai),
            "anthropic" => Some(Self::Anthropic),
            "minimax" => Some(Self::Minimax),
            "minimax-cn" => Some(Self::MinimaxCn),
            "gemini" => Some(Self::Gemini),
            "deepseek" => Some(Self::Deepseek),
            "openrouter" => Some(Self::Openrouter),
            "ollama" => Some(Self::Ollama),
            "groq" => Some(Self::Groq),
            "mistral" => Some(Self::Mistral),
            "xai" => Some(Self::Xai),
            "openai-compatible" => Some(Self::OpenaiCompatible),
            _ => None,
        }
    }

    pub fn allows_keyless(self, base_url: Option<&str>) -> bool {
        match self {
            Self::Ollama => true,
            Self::OpenaiCompatible => base_url.is_some_and(is_local_endpoint),
            _ => false,
        }
    }

    fn agent_id(self) -> String {
        format!("configured-{}", self.as_str())
    }
}

/// An empty credential means "keep the existing one"; initial configuration requires a non-empty credential unless the provider supports keyless local operation.
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderUpdate {
    pub model_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
}

impl fmt::Debug for ProviderUpdate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProviderUpdate")
            .field("model_id", &self.model_id)
            .field("api_key", &self.api_key.as_ref().map(|_| "<redacted>"))
            .field("max_output_tokens", &self.max_output_tokens)
            .field("base_url", &self.base_url)
            .finish()
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ProviderStatus {
    pub provider: ProviderId,
    pub model_id: Option<String>,
    pub model_ref: Option<ModelRef>,
    pub agent_ref: Option<DefinitionRef>,
    pub credential_configured: bool,
    pub active: bool,
    pub host_managed: bool,
    pub max_output_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    pub restart_required: bool,
    /// A usable local configuration says nothing about remote authentication, quota or model health.
    pub health: &'static str,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredModel {
    provider: ProviderId,
    version: String,
    model_id: String,
    api_key: String,
    max_output_tokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    base_url: Option<String>,
    #[serde(default)]
    agent_ref: Option<DefinitionRef>,
    #[serde(default)]
    activation_intent: Option<ActivationIntent>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ActivationIntent {
    expected_revision: u64,
    config: AgentConfig,
}

impl StoredModel {
    fn reference(&self) -> ModelRef {
        ModelRef {
            id: self.provider.agent_id(),
            version: self.version.clone(),
        }
    }

    fn build_model(&self) -> AgentModel {
        let mut router =
            ModelRouterConfig::new(format!("{}/{}", self.provider.as_str(), self.model_id));
        if !self.api_key.is_empty() {
            router = router.with_api_key(self.api_key.clone());
        }
        if let Some(base_url) = &self.base_url {
            router = router.with_base_url(base_url.clone());
        }
        AgentModel::Router(router)
    }

    fn validate(&self) -> io::Result<()> {
        validate_model_id(&self.model_id)?;
        if let Some(base_url) = &self.base_url {
            validate_base_url(base_url)?;
        }
        if !self.api_key.is_empty() {
            validate_key(&self.api_key)?;
        } else if !self.provider.allows_keyless(self.base_url.as_deref()) {
            return Err(invalid("API Key is required for this provider"));
        }
        if self.version.is_empty() || self.max_output_tokens == 0 {
            return Err(invalid(
                "invalid model configuration version or output limit",
            ));
        }
        if self.agent_ref.as_ref().is_some_and(|reference| {
            reference.kind != DefinitionKind::Agent || reference.id != self.provider.agent_id()
        }) {
            return Err(invalid("invalid managed agent reference"));
        }
        if self.activation_intent.as_ref().is_some_and(|intent| {
            intent.expected_revision >= i64::MAX as u64
                || intent.config.model_ref != self.reference()
                || intent.config.model_settings.max_output_tokens != self.max_output_tokens
        }) {
            return Err(invalid("invalid managed agent activation intent"));
        }
        Ok(())
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredConfig {
    format_version: u32,
    models: Vec<StoredModel>,
}

/// Owned by the host and called serially; every version is recorded so old runs can resume after a restart.
pub struct ProviderStore {
    path: PathBuf,
    config: StoredConfig,
    active_agents: BTreeMap<ProviderId, DefinitionRef>,
}

impl fmt::Debug for ProviderStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProviderStore")
            .field("configuration", &"<private>")
            .finish()
    }
}

impl ProviderStore {
    pub fn default_path(database: &Path) -> PathBuf {
        let mut path = database.as_os_str().to_os_string();
        path.push(".providers.json");
        PathBuf::from(path)
    }

    pub fn open(path: impl Into<PathBuf>) -> io::Result<Self> {
        let path = path.into();
        let config = match read_config(&path) {
            Ok(config) => config,
            Err(error) if error.kind() == io::ErrorKind::NotFound => StoredConfig {
                format_version: 1,
                models: vec![],
            },
            Err(error) => return Err(error),
        };
        Ok(Self {
            path,
            config,
            active_agents: BTreeMap::new(),
        })
    }

    /// Call only before `Runtime::open`; the registry of a running runtime is never hot-swapped.
    pub fn register(&mut self, registry: &mut Registry) -> ruza::Result<()> {
        for stored in &self.config.models {
            registry.register_model_source(
                stored.reference(),
                stored.provider.as_str(),
                stored.build_model(),
            )?;
        }
        Ok(())
    }

    pub async fn status(&self, runtime: &Runtime) -> ruza::Result<Vec<ProviderStatus>> {
        let sources = runtime.model_sources();
        let catalog = runtime.catalog().await?;
        let mut bindings = Vec::new();
        for agent in catalog
            .agents
            .iter()
            .filter(|agent| agent.unavailable_reason.is_none())
        {
            let reference = DefinitionRef {
                kind: DefinitionKind::Agent,
                id: agent.id.clone(),
                version: agent.version.clone(),
            };
            let model_ref = match runtime.get_published_agent(&reference).await? {
                Some(published) => published.config.model_ref,
                None => ModelRef {
                    id: agent.id.clone(),
                    version: agent.version.clone(),
                },
            };
            bindings.push((model_ref, reference));
        }
        Ok(ProviderId::ALL
            .into_iter()
            .map(|provider| {
                let mut status = self.provider_status(provider);
                if self.latest(provider).is_none() {
                    let matching = |source: &&ruza::ModelSource| {
                        source.provider == provider.as_str() && source.available
                    };
                    let agent_for = |source: &ruza::ModelSource| {
                        bindings
                            .iter()
                            .find(|(model_ref, _)| *model_ref == source.reference)
                            .map(|(_, reference)| reference)
                    };
                    if let Some(source) = sources
                        .iter()
                        .filter(matching)
                        .find(|source| agent_for(source).is_some())
                        .or_else(|| sources.iter().find(matching))
                    {
                        status.model_id = Some(source.model.clone());
                        status.model_ref = Some(source.reference.clone());
                        status.credential_configured = true;
                        status.agent_ref = agent_for(source).cloned();
                        status.active = status.agent_ref.is_some();
                        status.host_managed = true;
                    }
                }
                status
            })
            .collect())
    }

    pub fn provider_status(&self, provider: ProviderId) -> ProviderStatus {
        let latest = self.latest(provider);
        ProviderStatus {
            provider,
            model_id: latest.map(|model| model.model_id.clone()),
            model_ref: latest.map(StoredModel::reference),
            agent_ref: self.active_agents.get(&provider).cloned(),
            credential_configured: latest.is_some_and(|model| !model.api_key.is_empty()),
            active: self.active_agents.contains_key(&provider),
            host_managed: false,
            max_output_tokens: latest.map(|model| model.max_output_tokens),
            base_url: latest.and_then(|model| model.base_url.clone()),
            restart_required: false,
            health: "not_checked",
        }
    }

    fn save(
        &mut self,
        provider: ProviderId,
        request: ProviderUpdate,
    ) -> io::Result<ProviderStatus> {
        let model_id = request.model_id.trim().to_string();
        validate_model_id(&model_id)?;
        let previous = self.latest(provider);
        let base_url = match request.base_url {
            Some(url) if !url.trim().is_empty() => {
                let trimmed = url.trim().to_string();
                validate_base_url(&trimmed)?;
                Some(trimmed)
            }
            Some(_) => None,
            None => previous.and_then(|model| model.base_url.clone()),
        };
        let api_key = match request.api_key {
            Some(key) if !key.trim().is_empty() => {
                validate_key(&key)?;
                key
            }
            _ => {
                if let Some(prev) = previous {
                    prev.api_key.clone()
                } else if provider.allows_keyless(base_url.as_deref()) {
                    String::new()
                } else {
                    return Err(invalid(
                        "API Key must be provided for initial configuration",
                    ));
                }
            }
        };
        if api_key.is_empty() && !provider.allows_keyless(base_url.as_deref()) {
            return Err(invalid("API Key must be provided for non-local endpoints"));
        }
        let max_output_tokens = request
            .max_output_tokens
            .or_else(|| previous.map(|model| model.max_output_tokens))
            .unwrap_or(1024);
        if max_output_tokens == 0 {
            return Err(invalid("max output tokens must be greater than zero"));
        }
        if previous.is_some_and(|model| {
            model.model_id == model_id
                && model.api_key == api_key
                && model.max_output_tokens == max_output_tokens
                && model.base_url == base_url
        }) {
            return Ok(self.provider_status(provider));
        }
        let mut config = self.config.clone();
        config.models.push(StoredModel {
            provider,
            version: uuid::Uuid::new_v4().simple().to_string(),
            model_id,
            api_key,
            max_output_tokens,
            base_url,
            agent_ref: None,
            activation_intent: None,
        });
        write_config(&self.path, &config)?;
        self.config = config;
        self.active_agents.remove(&provider);
        Ok(self.provider_status(provider))
    }

    pub fn demo_mode(runtime: &Runtime) -> bool {
        !runtime
            .model_sources()
            .iter()
            .any(|source| source.provider != "scripted" && source.available)
    }

    pub async fn save_and_activate(
        &mut self,
        runtime: &Runtime,
        provider: ProviderId,
        request: ProviderUpdate,
    ) -> ruza::Result<ProviderStatus> {
        // Reject ordinary user draft conflicts first; the persisted intent still covers the crash window after the pre-check.
        let draft = runtime.get_agent_draft(&provider.agent_id()).await?;
        if let Some(draft) = draft {
            let current_ref = runtime
                .catalog()
                .await?
                .agents
                .into_iter()
                .find(|agent| agent.id == provider.agent_id())
                .map(|agent| DefinitionRef {
                    kind: DefinitionKind::Agent,
                    id: agent.id,
                    version: agent.version,
                });
            let current = match current_ref {
                Some(reference) => runtime.get_published_agent(&reference).await?,
                None => None,
            };
            let owned = self
                .latest(provider)
                .and_then(|stored| stored.activation_intent.as_ref())
                .is_some_and(|intent| {
                    draft.revision == intent.expected_revision + 1 && draft.config == intent.config
                });
            if !owned
                && current
                    .as_ref()
                    .is_none_or(|current| current.config != draft.config)
            {
                return Err(ruza::Error::Conflict(
                    "managed agent has unpublished draft, please resolve draft before retrying model configuration".into(),
                ));
            }
        }
        self.save(provider, request).map_err(safe_storage_error)?;
        self.activate(runtime, provider).await?;
        Ok(self.provider_status(provider))
    }

    pub async fn activate_all(&mut self, runtime: &Runtime) -> ruza::Result<()> {
        for provider in ProviderId::ALL {
            if self.latest(provider).is_some() {
                match self.activate(runtime, provider).await {
                    Ok(()) => {}
                    Err(ruza::Error::Conflict(_)) => {
                        // Keep the pending state and keep serving the API so the user can resolve the draft and retry.
                        self.active_agents.remove(&provider);
                        tracing::warn!(target: "ruza_server", provider = provider.as_str(), "model configuration waiting on pending draft or identifier conflict");
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(())
    }

    async fn activate(&mut self, runtime: &Runtime, provider: ProviderId) -> ruza::Result<()> {
        let stored = self
            .latest(provider)
            .cloned()
            .ok_or_else(|| ruza::Error::Invalid("model is not configured yet".into()))?;
        let reference = stored.reference();
        if !runtime
            .model_sources()
            .iter()
            .any(|source| source.reference == reference)
        {
            runtime
                .register_model_source(reference.clone(), provider.as_str(), stored.build_model())
                .await?;
        }
        // A completed managed publish keeps its exact reference and never overwrites later user edits or unpublished drafts.
        if let Some(agent_ref) = &stored.agent_ref
            && let Some(published) = runtime.get_published_agent(agent_ref).await?
        {
            if published.config.model_ref != reference {
                return Err(ruza::Error::Conflict(
                    "published reference of managed model does not match".into(),
                ));
            }
            self.active_agents.insert(provider, agent_ref.clone());
            return Ok(());
        }
        let id = provider.agent_id();
        // The SDK rejects identifiers that collide with static host agents here.
        let draft = runtime.get_agent_draft(&id).await?;
        let current_ref = runtime
            .catalog()
            .await?
            .agents
            .into_iter()
            .find(|agent| agent.id == id)
            .map(|agent| DefinitionRef {
                kind: DefinitionKind::Agent,
                id: id.clone(),
                version: agent.version,
            });
        let current = match current_ref.as_ref() {
            Some(reference) => runtime.get_published_agent(reference).await?,
            None => None,
        };
        if let Some(current) = &current
            && current.config.model_ref == reference
            && current.config.model_settings.max_output_tokens == stored.max_output_tokens
        {
            return self.complete_activation(provider, &stored.version, current.reference.clone());
        }
        let owned_draft = match (&stored.activation_intent, &draft) {
            (Some(intent), Some(draft)) => {
                draft.revision == intent.expected_revision + 1 && draft.config == intent.config
            }
            _ => false,
        };
        if !owned_draft
            && draft.as_ref().is_some_and(|draft| {
                current
                    .as_ref()
                    .is_none_or(|current| draft.config != current.config)
            })
        {
            return Err(ruza::Error::Conflict(
                "managed agent has unpublished draft, please publish or resolve draft before retrying model configuration".into(),
            ));
        }
        let intent = if owned_draft {
            stored
                .activation_intent
                .clone()
                .expect("managed draft intent verified")
        } else {
            let mut config = current
                .map(|current| current.config)
                .unwrap_or_else(|| AgentConfig {
                    model_ref: reference.clone(),
                    instructions: "You are a helpful assistant.".into(),
                    tool_refs: vec![],
                    max_steps: 8,
                    model_settings: Default::default(),
                    structured_output: None,
                    ruza_max_output_retries: 0,
                    max_processor_retries: 0,
                    input_processors: vec![],
                    output_processors: vec![],
                    delegates: vec![],
                    tool_result_processors: vec![],
                    llm_response_processors: vec![],
                    context_budget: None,
                    response_cache: None,
                });
            config.model_ref = reference;
            config.model_settings.max_output_tokens = stored.max_output_tokens;
            let intent = ActivationIntent {
                expected_revision: draft.as_ref().map_or(0, |draft| draft.revision),
                config,
            };
            let mut next = self.config.clone();
            next.models
                .iter_mut()
                .find(|model| model.version == stored.version)
                .expect("current configuration version exists")
                .activation_intent = Some(intent.clone());
            write_config(&self.path, &next).map_err(safe_storage_error)?;
            self.config = next;
            intent
        };
        let revision = if owned_draft {
            intent.expected_revision + 1
        } else {
            runtime
                .save_agent_draft(&id, intent.expected_revision, intent.config)
                .await?
                .revision
        };
        let agent_ref = runtime.publish_agent_config(&id, revision).await?;
        self.complete_activation(provider, &stored.version, agent_ref)
    }

    fn complete_activation(
        &mut self,
        provider: ProviderId,
        version: &str,
        reference: DefinitionRef,
    ) -> ruza::Result<()> {
        let mut next = self.config.clone();
        let stored = next
            .models
            .iter_mut()
            .find(|model| model.version == version)
            .expect("current configuration version exists");
        stored.agent_ref = Some(reference.clone());
        stored.activation_intent = None;
        write_config(&self.path, &next).map_err(safe_storage_error)?;
        self.config = next;
        self.active_agents.insert(provider, reference);
        Ok(())
    }

    fn latest(&self, provider: ProviderId) -> Option<&StoredModel> {
        self.config
            .models
            .iter()
            .rev()
            .find(|model| model.provider == provider)
    }
}

fn safe_storage_error(error: io::Error) -> ruza::Error {
    if error.kind() == io::ErrorKind::InvalidInput {
        ruza::Error::Invalid(
            "invalid model configuration, please check model ID, API Key, and output limit; API Key is required for initial configuration".into(),
        )
    } else {
        ruza::Error::Internal("failed to save private model configuration".into())
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn validate_model_id(model_id: &str) -> io::Result<()> {
    if model_id.is_empty()
        || model_id.len() > 512
        || model_id.chars().any(char::is_whitespace)
        || model_id.chars().any(char::is_control)
    {
        return Err(invalid(
            "model ID must be a non-empty string without whitespace and at most 512 bytes",
        ));
    }
    Ok(())
}

fn validate_key(key: &str) -> io::Result<()> {
    if key.trim().is_empty()
        || key.len() > 16 * 1024
        || key.chars().any(char::is_control)
        || key.trim() != key
    {
        return Err(invalid("invalid API Key format"));
    }
    Ok(())
}

fn validate_base_url(url: &str) -> io::Result<()> {
    if url.is_empty()
        || url.len() > 2048
        || url != url.trim()
        || url.chars().any(char::is_whitespace)
        || url.chars().any(char::is_control)
    {
        return Err(invalid("invalid provider base URL"));
    }
    let uri: axum::http::Uri = url
        .parse()
        .map_err(|_| invalid("invalid provider base URL"))?;
    let Some(scheme) = uri.scheme_str() else {
        return Err(invalid("provider base URL must use http or https"));
    };
    if !matches!(scheme, "http" | "https") {
        return Err(invalid("provider base URL must use http or https"));
    }
    let Some(authority) = uri.authority() else {
        return Err(invalid("provider base URL must include a host"));
    };
    if authority.as_str().contains('@') || authority.host().is_empty() {
        return Err(invalid(
            "provider base URL must not embed credentials and must include a host",
        ));
    }
    if uri.query().is_some() {
        return Err(invalid(
            "provider base URL must not contain query parameters",
        ));
    }
    Ok(())
}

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

#[cfg(unix)]
fn check_file(file: &std::fs::File) -> io::Result<()> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.nlink() != 1 {
        return Err(invalid(
            "model credential configuration must be a standalone regular file",
        ));
    }
    if metadata.permissions().mode() & 0o777 != 0o600
        || metadata.uid() != unsafe { libc::geteuid() }
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "model credential configuration must be owned by current user with 0600 permissions",
        ));
    }
    if metadata.len() > MAX_CONFIG_BYTES {
        return Err(invalid("model credential configuration exceeds size limit"));
    }
    Ok(())
}

#[cfg(unix)]
fn read_config(path: &Path) -> io::Result<StoredConfig> {
    use std::{io::Read, os::unix::fs::OpenOptionsExt};
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    check_file(&file)?;
    let config: StoredConfig =
        serde_json::from_reader(file.take(MAX_CONFIG_BYTES + 1)).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid model credential configuration format",
            )
        })?;
    if config.format_version != 1 {
        return Err(invalid(
            "unsupported model credential configuration version",
        ));
    }
    let mut versions = BTreeSet::new();
    for model in &config.models {
        model.validate()?;
        if !versions.insert(&model.version) {
            return Err(invalid("duplicate model credential configuration version"));
        }
    }
    Ok(config)
}

#[cfg(unix)]
fn write_config(path: &Path, config: &StoredConfig) -> io::Result<()> {
    use std::{
        io::Write,
        os::unix::fs::{OpenOptionsExt, PermissionsExt},
    };
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let parent_metadata = std::fs::symlink_metadata(parent)?;
    if !parent_metadata.is_dir() || parent_metadata.file_type().is_symlink() {
        return Err(invalid(
            "model credential configuration parent directory must be a real directory",
        ));
    }
    match std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
    {
        Ok(file) => check_file(&file)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    let bytes = serde_json::to_vec(config)
        .map_err(|_| invalid("failed to encode model credential configuration"))?;
    if bytes.len() as u64 > MAX_CONFIG_BYTES {
        return Err(invalid("model credential configuration exceeds size limit"));
    }
    let mut temporary = tempfile::NamedTempFile::new_in(parent)?;
    temporary
        .as_file()
        .set_permissions(std::fs::Permissions::from_mode(0o600))?;
    temporary.write_all(&bytes)?;
    temporary.as_file().sync_all()?;
    temporary.persist(path).map_err(|error| error.error)?;
    std::fs::File::open(parent)?.sync_all()?;
    Ok(())
}

#[cfg(not(unix))]
fn read_config(path: &Path) -> io::Result<StoredConfig> {
    if !path.exists() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "model credential configuration file does not exist",
        ));
    }
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "secure persistence of model credentials is not supported on this platform",
    ))
}

#[cfg(not(unix))]
fn write_config(_path: &Path, _config: &StoredConfig) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "secure persistence of model credentials is not supported on this platform",
    ))
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};

    fn request(model_id: &str, api_key: Option<&str>) -> ProviderUpdate {
        ProviderUpdate {
            model_id: model_id.into(),
            api_key: api_key.map(str::to_string),
            max_output_tokens: Some(512),
            base_url: None,
        }
    }

    #[tokio::test]
    async fn configuration_keeps_credentials_private_and_registers_all_versions_after_restart() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("providers.json");
        let mut store = ProviderStore::open(&path).unwrap();
        let database = directory.path().join("workspace.db");
        let runtime = Runtime::open(&database, Registry::new()).await.unwrap();
        let first = store
            .save_and_activate(
                &runtime,
                ProviderId::Openai,
                request("user-model-a", Some("test-private-sentinel")),
            )
            .await
            .unwrap();
        assert!(first.active);
        assert!(!first.restart_required);
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let serialized = serde_json::to_string(&store.status(&runtime).await.unwrap()).unwrap();
        assert!(!serialized.contains("test-private-sentinel"));
        assert!(!format!("{store:?}").contains("test-private-sentinel"));
        assert!(
            !format!("{:?}", request("model", Some("test-private-sentinel")))
                .contains("test-private-sentinel")
        );

        let second = store
            .save_and_activate(
                &runtime,
                ProviderId::Openai,
                request("user-model-b", Some("")),
            )
            .await
            .unwrap();
        assert!(second.active);
        assert_ne!(first.model_ref, second.model_ref);
        assert_eq!(store.config.models[1].api_key, "test-private-sentinel");
        let first_published = runtime
            .get_published_agent(first.agent_ref.as_ref().unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(Some(first_published.config.model_ref), first.model_ref);
        runtime
            .shutdown(std::time::Duration::from_secs(2))
            .await
            .unwrap();
        drop(runtime);

        let mut latest = ProviderStore::open(&path).unwrap();
        let mut registry = Registry::new();
        latest.register(&mut registry).unwrap();
        let sources = registry.model_sources();
        assert_eq!(sources.len(), 2);
        assert!(
            sources
                .iter()
                .any(|source| Some(&source.reference) == first.model_ref.as_ref())
        );
        assert!(
            sources
                .iter()
                .any(|source| Some(&source.reference) == second.model_ref.as_ref())
        );
        let runtime = Runtime::open(&database, registry).await.unwrap();
        latest.activate_all(&runtime).await.unwrap();
        let recovered = latest.provider_status(ProviderId::Openai);
        assert!(recovered.active);
        assert_eq!(recovered.agent_ref, second.agent_ref);
        assert!(
            !serde_json::to_string(&sources)
                .unwrap()
                .contains("test-private-sentinel")
        );
    }

    #[test]
    fn blank_key_never_deletes_and_unchanged_updates_keep_version() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = ProviderStore::open(directory.path().join("providers.json")).unwrap();
        for api_key in [None, Some(""), Some("  ")] {
            assert!(
                store
                    .save(ProviderId::Anthropic, request("user-model", api_key))
                    .is_err()
            );
        }
        let first = store
            .save(
                ProviderId::Anthropic,
                request("user-model", Some("private-test-key")),
            )
            .unwrap();
        for api_key in [None, Some(""), Some("  ")] {
            let unchanged = store
                .save(ProviderId::Anthropic, request("user-model", api_key))
                .unwrap();
            assert_eq!(first.model_ref, unchanged.model_ref);
        }
        assert_eq!(store.config.models.len(), 1);
    }

    #[test]
    fn unsafe_files_and_invalid_configuration_are_rejected_without_echoing_credentials() {
        let directory = tempfile::tempdir().unwrap();
        let target = directory.path().join("private.json");
        let link = directory.path().join("symlink.json");
        let mut store = ProviderStore::open(&target).unwrap();
        store
            .save(
                ProviderId::MinimaxCn,
                request("model", Some("private-test-key")),
            )
            .unwrap();
        symlink(&target, &link).unwrap();
        assert!(ProviderStore::open(&link).is_err());
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(ProviderStore::open(&target).is_err());
        assert!(
            store
                .save(ProviderId::MinimaxCn, request("other-model", None))
                .is_err()
        );
        assert_eq!(store.config.models.len(), 1);

        let invalid_request = request("contains\nprivate-test-key", Some("private-test-key"));
        let error = store.save(ProviderId::Openai, invalid_request).unwrap_err();
        assert!(!error.to_string().contains("private-test-key"));
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::fs::write(&target, b"{\"api_key\":\"private-test-key\"").unwrap();
        let error = ProviderStore::open(&target).unwrap_err();
        assert!(!error.to_string().contains("private-test-key"));
    }

    #[tokio::test]
    async fn all_supported_provider_routes_are_registered_without_guessing_model_names() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = ProviderStore::open(directory.path().join("providers.json")).unwrap();
        for provider in ProviderId::ALL {
            store
                .save(
                    provider,
                    request("explicit-user-model", Some("private-test-key")),
                )
                .unwrap();
        }
        let mut registry = Registry::new();
        store.register(&mut registry).unwrap();
        assert_eq!(registry.model_sources().len(), ProviderId::ALL.len());
        let runtime = Runtime::open(directory.path().join("workspace.db"), registry)
            .await
            .unwrap();
        store.activate_all(&runtime).await.unwrap();
        assert!(store.status(&runtime).await.unwrap().iter().all(|status| {
            status.credential_configured
                && status.active
                && !status.restart_required
                && status.health == "not_checked"
        }));
    }

    #[tokio::test]
    async fn unpublished_user_draft_is_not_published_and_existing_instructions_are_preserved() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = ProviderStore::open(directory.path().join("providers.json")).unwrap();
        let runtime = Runtime::open(directory.path().join("workspace.db"), Registry::new())
            .await
            .unwrap();
        store
            .save_and_activate(
                &runtime,
                ProviderId::Openai,
                request("first-model", Some("private-test-key")),
            )
            .await
            .unwrap();
        let mut draft = runtime
            .get_agent_draft("configured-openai")
            .await
            .unwrap()
            .unwrap();
        draft.config.instructions = "user custom instructions".into();
        let edited = runtime
            .save_agent_draft("configured-openai", draft.revision, draft.config.clone())
            .await
            .unwrap();
        let error = store
            .save_and_activate(&runtime, ProviderId::Openai, request("second-model", None))
            .await
            .unwrap_err();
        assert!(matches!(error, ruza::Error::Conflict(_)));
        assert_eq!(
            runtime
                .get_agent_draft("configured-openai")
                .await
                .unwrap()
                .unwrap()
                .revision,
            edited.revision
        );
        runtime
            .publish_agent_config("configured-openai", edited.revision)
            .await
            .unwrap();
        let status = store
            .save_and_activate(&runtime, ProviderId::Openai, request("second-model", None))
            .await
            .unwrap();
        let published = runtime
            .get_published_agent(status.agent_ref.as_ref().unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(published.config.instructions, "user custom instructions");
        assert_eq!(store.config.models.len(), 2);
    }

    #[tokio::test]
    async fn stored_activation_intent_recovers_after_draft_commit_without_publishing_unowned_drafts()
     {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("providers.json");
        let mut store = ProviderStore::open(&path).unwrap();
        store
            .save(
                ProviderId::Anthropic,
                request("model", Some("private-test-key")),
            )
            .unwrap();
        let mut registry = Registry::new();
        store.register(&mut registry).unwrap();
        let runtime = Runtime::open(directory.path().join("workspace.db"), registry)
            .await
            .unwrap();
        let config = AgentConfig {
            model_ref: store.config.models[0].reference(),
            instructions: "confirmed instructions before recovery".into(),
            tool_refs: vec![],
            max_steps: 8,
            model_settings: ruza::ModelSettings {
                max_output_tokens: 512,
                ..Default::default()
            },
            structured_output: None,
            ruza_max_output_retries: 0,
            max_processor_retries: 0,
            input_processors: vec![],
            output_processors: vec![],
            tool_result_processors: vec![],
            llm_response_processors: vec![],
            delegates: vec![],
            context_budget: None,
            response_cache: None,
        };
        store.config.models[0].activation_intent = Some(ActivationIntent {
            expected_revision: 0,
            config: config.clone(),
        });
        write_config(&path, &store.config).unwrap();
        runtime
            .save_agent_draft("configured-anthropic", 0, config)
            .await
            .unwrap();
        let mut reopened = ProviderStore::open(&path).unwrap();
        reopened.activate_all(&runtime).await.unwrap();
        assert!(reopened.provider_status(ProviderId::Anthropic).active);
        assert_eq!(
            runtime
                .get_agent_draft("configured-anthropic")
                .await
                .unwrap()
                .unwrap()
                .revision,
            1
        );
    }

    #[tokio::test]
    async fn pending_configuration_conflict_does_not_block_startup_or_modify_user_draft() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("providers.json");
        let mut store = ProviderStore::open(&path).unwrap();
        let runtime = Runtime::open(directory.path().join("workspace.db"), Registry::new())
            .await
            .unwrap();
        store
            .save_and_activate(
                &runtime,
                ProviderId::Openai,
                request("first-model", Some("private-test-key")),
            )
            .await
            .unwrap();
        let mut draft = runtime
            .get_agent_draft("configured-openai")
            .await
            .unwrap()
            .unwrap();
        draft.config.instructions = "unpublished user instructions".into();
        let edited = runtime
            .save_agent_draft("configured-openai", draft.revision, draft.config)
            .await
            .unwrap();
        // Simulates the window where the private file is saved but the process exits before the runtime activates it.
        store
            .save(ProviderId::Openai, request("second-model", None))
            .unwrap();
        let mut reopened = ProviderStore::open(&path).unwrap();
        reopened.activate_all(&runtime).await.unwrap();
        assert!(!reopened.provider_status(ProviderId::Openai).active);
        assert_eq!(
            runtime
                .get_agent_draft("configured-openai")
                .await
                .unwrap()
                .unwrap()
                .config,
            edited.config
        );
        runtime
            .publish_agent_config("configured-openai", edited.revision)
            .await
            .unwrap();
        let status = reopened
            .save_and_activate(&runtime, ProviderId::Openai, request("second-model", None))
            .await
            .unwrap();
        assert!(status.active);
    }

    #[tokio::test]
    async fn host_managed_status_exposes_only_verified_agent_reference() {
        let directory = tempfile::tempdir().unwrap();
        let store = ProviderStore::open(directory.path().join("providers.json")).unwrap();
        let mut registry = Registry::new();
        registry
            .register_agent(ruza::AgentDefinition {
                id: "host-agent".into(),
                version: "1".into(),
                model: AgentModel::router_with_key(
                    "anthropic/user-selected-model",
                    "private-test-key",
                ),
                instructions: "host-managed assistant".into(),
                tools: vec![],
                max_steps: 8,
                model_settings: Default::default(),
                structured_output: None,
                ruza_max_output_retries: 0,
                max_processor_retries: 0,
                input_processors: vec![],
                output_processors: vec![],
                delegates: vec![],
                delegate_descriptions: Default::default(),
                max_concurrent_tools: 8,
                tool_result_processors: vec![],
                llm_response_processors: vec![],
                context_budget: None,
                response_cache: None,
                fallback_models: Vec::new(),
                tool_search: None,
            })
            .unwrap();
        let runtime = Runtime::open(directory.path().join("workspace.db"), registry)
            .await
            .unwrap();
        let status = store
            .status(&runtime)
            .await
            .unwrap()
            .into_iter()
            .find(|status| status.provider == ProviderId::Anthropic)
            .unwrap();
        assert!(status.host_managed && status.credential_configured && status.active);
        assert_eq!(status.agent_ref.unwrap().id, "host-agent");
        assert!(!ProviderStore::demo_mode(&runtime));
    }

    #[tokio::test]
    async fn keyless_ollama_and_custom_base_url_persist_and_reject_embedded_credentials() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("providers.json");
        let database = directory.path().join("workspace.db");
        let mut store = ProviderStore::open(&path).unwrap();
        let runtime = Runtime::open(&database, Registry::new()).await.unwrap();

        let ollama = store
            .save_and_activate(
                &runtime,
                ProviderId::Ollama,
                ProviderUpdate {
                    model_id: "llama3.2".into(),
                    api_key: None,
                    max_output_tokens: Some(1024),
                    base_url: Some("http://127.0.0.1:11434/v1".into()),
                },
            )
            .await
            .unwrap();
        assert!(ollama.active);
        assert!(!ollama.credential_configured);
        assert!(!ollama.host_managed);
        assert_eq!(
            ollama.base_url.as_deref(),
            Some("http://127.0.0.1:11434/v1")
        );

        let listed = store
            .status(&runtime)
            .await
            .unwrap()
            .into_iter()
            .find(|item| item.provider == ProviderId::Ollama)
            .unwrap();
        assert!(listed.active);
        assert!(!listed.credential_configured);
        assert!(!listed.host_managed);
        assert_eq!(
            listed.base_url.as_deref(),
            Some("http://127.0.0.1:11434/v1")
        );

        assert!(
            store
                .save(
                    ProviderId::Openrouter,
                    ProviderUpdate {
                        model_id: "vendor-model".into(),
                        api_key: Some("private-test-key".into()),
                        max_output_tokens: Some(512),
                        base_url: Some("https://user:secret@openrouter.example/v1".into()),
                    },
                )
                .is_err()
        );
        assert!(
            store
                .save(
                    ProviderId::OpenaiCompatible,
                    ProviderUpdate {
                        model_id: "remote-model".into(),
                        api_key: None,
                        max_output_tokens: Some(512),
                        base_url: Some("https://api.remote.example/v1".into()),
                    },
                )
                .is_err()
        );
    }
}
