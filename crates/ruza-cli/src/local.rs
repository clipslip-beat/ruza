//! Local mode: the coding agent and a private `/v1` server inside the `ruza` process.
//!
//! The interface still talks to the agent only through the public protocol. The server listens on
//! a random loopback port and requires a random bearer token, so other local processes cannot
//! drive the session.

use crate::config::fnv1a;
use ruza::{
    AgentDefinition, AgentModel, AgentSelection, DefinitionKind, DefinitionRef, ModelRef,
    ModelRouterConfig, ModelSettings, Registry, Runtime, ScriptedTurn,
};
use ruza_client::{ApiClient, ConnectionConfig};
use ruza_tools::{ApprovalPolicy, Checkpoints, Sandbox, Workspace};
use serde_json::json;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{sync::oneshot, task::JoinHandle};

/// Identifier of the built-in coding agent.
pub const AGENT_ID: &str = "ruza";
/// Read-only specialist subagent for fast codebase exploration.
pub const EXPLORER_AGENT_ID: &str = "ruza-explorer";
/// Read-only specialist subagent for code review and bug finding.
pub const REVIEWER_AGENT_ID: &str = "ruza-reviewer";
/// Model label used when `--offline` is enabled.
pub const OFFLINE_MODEL_ID: &str = "scripted/offline";

/// Long tasks take hundreds of model calls; this only stops one that never ends.
pub const DEFAULT_MAX_STEPS: usize = 1_000;
pub const DEFAULT_MAX_OUTPUT_TOKENS: u64 = 8192;
pub const DEFAULT_MAX_SUBAGENTS: usize = 8;
pub const MAX_SUBAGENTS_LIMIT: usize = ruza::MAX_CONCURRENT_LOCAL_CHILDREN;

const SUBAGENT_MAX_STEPS: usize = 24;
/// What the model reads about the subagents, by alias.
const SUBAGENT_DESCRIPTIONS: [(&str, &str); 2] = [
    (
        "explorer",
        "Fast read-only subagent: maps modules, traces calls, answers questions about the code.",
    ),
    (
        "reviewer",
        "Read-only subagent: looks for bugs, broken invariants, edge cases and regressions in changes.",
    ),
];
const MAX_CONCURRENT_TOOLS: usize = 8;
/// How often a reply that does not fit its schema is sent back to the model.
const MAX_OUTPUT_RETRIES: usize = 2;
/// Per model call; long replies from slow providers need more than the SDK default.
const STEP_TIMEOUT_MS: u64 = 300_000;
/// A long task should outlast a passing rate limit: five retries back off for about half a minute.
const MODEL_RETRIES: u32 = 5;

/// Every model provider supported by `ModelRouterConfig` in `ruza`.
pub const SUPPORTED_PROVIDERS: &[&str] = &[
    "openai",
    "openai-chat",
    "openai-compatible",
    "anthropic",
    "gemini",
    "deepseek",
    "openrouter",
    "ollama",
    "groq",
    "mistral",
    "xai",
    "minimax",
    "minimax-cn",
];

#[derive(Clone, Debug)]
pub struct AgentSettings {
    pub model: String,
    pub base_url: Option<String>,
    /// Optional explicit in-memory API key override; never serialized to snapshots or logs.
    pub api_key: Option<String>,
    pub temperature: Option<f64>,
    pub approval: ApprovalPolicy,
    pub sandbox: Sandbox,
    pub web: bool,
    /// Credential variables that shell commands may read; the others are hidden from them.
    pub pass_env: Vec<String>,
    pub subagents: bool,
    pub max_subagents: usize,
    pub max_steps: usize,
    pub max_output_tokens: u64,
    pub checkpoints: Option<Checkpoints>,
    pub offline: bool,
    pub code_mode: bool,
    pub code_mode_wasm: Option<PathBuf>,
    pub wasm_plugin_dir: Option<PathBuf>,
    pub wasm_plugins: std::collections::BTreeMap<String, crate::config::WasmPluginConfig>,
    pub ruza_home: Option<PathBuf>,
    /// Model context window in tokens; inferred from the model name when unset.
    pub context_tokens: Option<u64>,
    /// Unsummarized history that triggers conversation compaction; `Some(0)` turns it off and
    /// `None` uses a quarter of the context window.
    pub compact_at_tokens: Option<u64>,
    /// Models (`provider/model`) tried in order when a model call fails before replying.
    pub fallback_models: Vec<String>,
    /// Let the session model title new sessions after their first reply (off unless set).
    pub titles: bool,
    /// JSON Schema that the final reply of the coding agents has to fit.
    pub output_schema: Option<serde_json::Value>,
}

impl AgentSettings {
    pub fn new(model: impl Into<String>, approval: ApprovalPolicy) -> Self {
        Self {
            model: model.into(),
            base_url: None,
            api_key: None,
            temperature: None,
            approval,
            sandbox: Sandbox::default(),
            web: true,
            pass_env: Vec::new(),
            subagents: true,
            max_subagents: DEFAULT_MAX_SUBAGENTS,
            max_steps: DEFAULT_MAX_STEPS,
            max_output_tokens: DEFAULT_MAX_OUTPUT_TOKENS,
            checkpoints: None,
            offline: false,
            code_mode: false,
            code_mode_wasm: None,
            wasm_plugin_dir: None,
            wasm_plugins: std::collections::BTreeMap::new(),
            context_tokens: None,
            compact_at_tokens: None,
            fallback_models: Vec::new(),
            // Interactive sessions opt in; a shared server does not spend tokens on titles unasked.
            titles: false,
            output_schema: None,
            ruza_home: None,
        }
    }
}

/// Reject requests for a capability omitted at compile time.
pub fn validate_code_mode(enabled: bool) -> Result<(), String> {
    if enabled && !cfg!(feature = "code-mode") {
        return Err(
            "this build does not include Code Mode; rebuild ruza-cli with --features code-mode"
                .into(),
        );
    }
    Ok(())
}

/// Validates an explicit backend selection before reading components or creating a runtime.
pub fn validate_code_mode_selection(enabled: bool, wasm: Option<&Path>) -> Result<(), String> {
    if wasm.is_some() && !cfg!(feature = "code-mode-wasm") {
        return Err("this build does not include the WebAssembly Code Mode backend; rebuild ruza-cli with --features code-mode-wasm".into());
    }
    validate_code_mode(enabled || wasm.is_some())
}

/// Registers one backend instance without granting it to any agent, returning its stable identity.
pub fn register_code_mode(registry: &mut Registry, wasm: Option<&Path>) -> Result<String, String> {
    validate_code_mode_selection(true, wasm)?;
    #[cfg(feature = "code-mode")]
    {
        use ruza::code_mode::{CodeModeBackend, QuickJsBackend};
        let backend: Arc<dyn CodeModeBackend> = match wasm {
            #[cfg(feature = "code-mode-wasm")]
            Some(path) => {
                let loaded = match crate::config::home() {
                    Ok(home) => ruza::code_mode::WasmtimeBackend::load_cached(
                        path,
                        home.join("cache").join("wasm"),
                    ),
                    Err(_) => ruza::code_mode::WasmtimeBackend::load(path),
                }
                .map_err(|error| format!("cannot load WebAssembly Code Mode component: {error}"))?;
                Arc::new(loaded)
            }
            #[cfg(not(feature = "code-mode-wasm"))]
            Some(_) => {
                return Err("this build does not include the WebAssembly Code Mode backend".into());
            }
            None => Arc::new(QuickJsBackend),
        };
        let identity = backend.identity().to_owned();
        registry
            .register_code_mode_with_backend("execute_js", "1", backend)
            .map_err(|error| format!("cannot register Code Mode: {error}"))?;
        Ok(identity)
    }
    #[cfg(not(feature = "code-mode"))]
    {
        let _ = registry;
        Err("this build does not include Code Mode".into())
    }
}

/// What registration produced: the agents to choose from and messages for the user.
#[derive(Debug, Default)]
pub struct Registered {
    /// `(agent id, model)`, the default model first.
    pub agents: Vec<(String, String)>,
    pub notices: Vec<String>,
    /// Whether the server summarizes long conversations itself.
    pub compaction: bool,
}

/// Context window of well-known models, in tokens; unknown models get a conservative default.
pub fn context_window_tokens(model: &str) -> u64 {
    let (provider, name) = model.split_once('/').unwrap_or(("", model));
    // Routed providers name the upstream model after their own prefix.
    let name = if provider == "openrouter" {
        name.split_once('/').map_or(name, |(_, rest)| rest)
    } else {
        name
    };
    let name = name.to_ascii_lowercase();
    if provider == "ollama" {
        32_768
    } else if name.starts_with("claude") {
        200_000
    } else if name.starts_with("gemini") || name.starts_with("gpt-4.1") {
        1_000_000
    } else if name.starts_with("gpt-5") {
        400_000
    } else if name.starts_with("o1") || name.starts_with("o3") || name.starts_with("o4") {
        200_000
    } else if name.starts_with("qwen3-coder") {
        256_000
    } else {
        128_000
    }
}

/// Token budget for one model request: the window minus the reply, never below a usable floor.
pub fn request_budget(window: u64, max_output_tokens: u64) -> ruza::ContextBudget {
    ruza::ContextBudget::new(window.saturating_sub(max_output_tokens).max(8_192))
}

/// Primary environment variable holding the API key of a model provider.
pub fn key_variable(provider: &str) -> Option<&'static str> {
    match provider {
        "openai" | "openai-chat" | "openai-compatible" => Some("OPENAI_API_KEY"),
        "anthropic" => Some("ANTHROPIC_API_KEY"),
        "gemini" => Some("GEMINI_API_KEY"),
        "deepseek" => Some("DEEPSEEK_API_KEY"),
        "openrouter" => Some("OPENROUTER_API_KEY"),
        "ollama" => Some("OLLAMA_API_KEY"),
        "groq" => Some("GROQ_API_KEY"),
        "mistral" => Some("MISTRAL_API_KEY"),
        "xai" => Some("XAI_API_KEY"),
        "minimax" | "minimax-cn" => Some("MINIMAX_API_KEY"),
        _ => None,
    }
}

/// Agent identifier for an additional model, e.g. `ruza-anthropic-claude-sonnet-4-5`.
pub fn agent_id_for(model: &str) -> String {
    let slug: String = model
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect();
    format!("{AGENT_ID}-{}", slug.trim_matches('-'))
}

/// Built-in offline scripted model so users can exercise sessions, read-only tools and output
/// streaming without configuring an external model provider or API key.
pub fn offline_model() -> AgentModel {
    let mut turns = Vec::with_capacity(33);
    turns.push(ScriptedTurn::tool_call(
        "offline-list",
        "list_dir",
        json!({}),
    ));
    for _ in 0..32 {
        turns.push(ScriptedTurn::text(
            "Offline mode active: listed the workspace root without calling an external model provider.",
        ));
    }
    AgentModel::Scripted { turns }
}

/// Validates and builds a routed `AgentModel`, applying optional custom `base_url` and an explicit
/// in-memory `api_key` override.
pub fn resolve_routed_model_with_key(
    model: &str,
    base_url: Option<&str>,
    api_key: Option<&str>,
) -> Result<AgentModel, String> {
    let Some((provider, name)) = model.split_once('/') else {
        return Err(format!(
            "unsupported model {model}. Use provider/model with one of: {}.",
            SUPPORTED_PROVIDERS.join(", ")
        ));
    };
    let Some(variable) = key_variable(provider) else {
        return Err(format!(
            "unsupported model {model}. Supported providers: {}.",
            SUPPORTED_PROVIDERS.join(", ")
        ));
    };
    if name.trim().is_empty() {
        return Err(format!(
            "model {model} has no model name after the provider"
        ));
    }
    let mut config = ModelRouterConfig::new(model.to_owned());
    let custom_url = base_url.map(str::trim).filter(|url| !url.is_empty());
    if let Some(url) = custom_url {
        config = config.with_base_url(url.to_owned());
    }
    if let Some(key) = api_key.map(str::trim).filter(|key| !key.is_empty()) {
        config = config.with_api_key(key.to_owned());
    } else if (provider == "openai-compatible" || custom_url.is_some())
        && std::env::var(variable)
            .ok()
            .filter(|value| !value.is_empty())
            .is_none()
        && std::env::var("RUZA_API_KEY")
            .ok()
            .filter(|value| !value.is_empty())
            .is_some()
    {
        config = config.with_api_key_env("RUZA_API_KEY");
    }
    let routed = AgentModel::Router(config);
    if !routed.available() {
        if provider == "openai-compatible" {
            return Err(format!(
                "OPENAI_API_KEY or RUZA_API_KEY is not set (or pass --api-key / a local --base-url) to use {model}"
            ));
        }
        if provider == "openai-chat" {
            return Err(format!(
                "{variable} or RUZA_API_KEY is not set (or pass --api-key / a local --base-url) to use {model}"
            ));
        }
        return Err(format!(
            "{variable} is not set; export it (or pass --api-key) to use {model}"
        ));
    }
    Ok(routed)
}

fn model_identity(model: &AgentModel) -> String {
    match model {
        AgentModel::Router(config) => format!(
            "{}|{}|{}",
            config.id,
            config.base_url.as_deref().unwrap_or_default(),
            config.api_key_env.as_deref().unwrap_or_default(),
        ),
        AgentModel::Scripted { .. } => OFFLINE_MODEL_ID.to_owned(),
        other => {
            let (provider, name) = other.provider_model();
            format!("{provider}/{name}")
        }
    }
}

/// Stands for everything a model is told about the tools named in `only`, or about all tools. An
/// agent's stored definition holds its tools' definitions, so its version has to change with them:
/// with a release of Ruza, or when an MCP server describes a tool in other words. Otherwise the
/// sessions of the project could not be opened any more.
fn definitions_digest(catalog: &ruza::Catalog, only: Option<&[String]>) -> String {
    let mut text = String::new();
    for tool in &catalog.tools {
        if only.is_none_or(|ids| ids.contains(&tool.id)) {
            text.push_str(&serde_json::to_string(tool).unwrap_or_default());
        }
    }
    format!("{:016x}", fnv1a(text.as_bytes()))
}

fn explorer_instructions(workspace: &Workspace) -> String {
    format!(
        "You are Ruza Explorer, a fast read-only codebase exploration specialist working in {root} on {os}.\n\
         \n\
         - Answer the delegated question using list_dir, find_files, search and read_file.\n\
         - Issue independent read_file, search, list_dir and find_files calls in parallel within a single turn.\n\
         - Return a concise, factual report citing exact relative file paths, line numbers and symbol names.\n\
         - You cannot edit files or run shell commands; never guess paths or signatures you have not verified.",
        root = workspace.root().display(),
        os = std::env::consts::OS,
    )
}

fn reviewer_instructions(workspace: &Workspace) -> String {
    format!(
        "You are Ruza Reviewer, a read-only code review specialist working in {root} on {os}.\n\
         \n\
         - Inspect the relevant files and modules in parallel with list_dir, find_files, search and read_file.\n\
         - Check for correctness bugs, race conditions, security hazards, broken invariants, edge cases and missing tests.\n\
         - Report concrete findings ordered by severity with exact file paths and line numbers, or state clearly when no issues are found.",
        root = workspace.root().display(),
        os = std::env::consts::OS,
    )
}

fn main_coding_instructions(
    workspace: &Workspace,
    web: bool,
    subagents: bool,
    max_subagents: usize,
) -> String {
    let mut instructions = ruza_tools::coding_instructions_with(workspace, web);
    if subagents {
        let cap = max_subagents.clamp(1, MAX_SUBAGENTS_LIMIT);
        instructions.push_str(&format!(
            "\n\nSubagents see only the `input` you pass: include exact paths, symbols and questions. Ask independent questions in parallel, up to {cap} at once."
        ));
    }
    instructions
}

/// Registers the coding tools, connected MCP tools, optional read-only specialist subagents and
/// one `ruza` coding agent per model.
///
/// The default model is required unless `settings.offline` is enabled; additional models without
/// credentials are skipped with a notice.
pub async fn register_coding_agents(
    registry: &mut Registry,
    workspace: &Workspace,
    settings: &AgentSettings,
    extra_models: &[String],
    mcp: &std::collections::BTreeMap<String, crate::config::McpServer>,
) -> Result<Registered, String> {
    validate_code_mode_selection(settings.code_mode, settings.code_mode_wasm.as_deref())?;
    if !(1..=ruza::MAX_AGENT_STEPS).contains(&settings.max_steps) {
        return Err(format!(
            "max_steps must be between 1 and {}",
            ruza::MAX_AGENT_STEPS
        ));
    }
    let code_mode = settings.code_mode || settings.code_mode_wasm.is_some();
    let (primary_label, default_model) = if settings.offline {
        (OFFLINE_MODEL_ID.to_owned(), offline_model())
    } else {
        (
            settings.model.clone(),
            resolve_routed_model_with_key(
                &settings.model,
                settings.base_url.as_deref(),
                settings.api_key.as_deref(),
            )?,
        )
    };
    let mut model_settings = ModelSettings::default()
        .with_max_output_tokens(settings.max_output_tokens)
        .with_step_timeout_ms(STEP_TIMEOUT_MS)
        .with_max_retries(MODEL_RETRIES);
    if let Some(temperature) = settings.temperature {
        model_settings = model_settings.with_temperature(temperature);
    }
    model_settings
        .validate()
        .map_err(|error| format!("invalid model settings: {error}"))?;

    let options = ruza_tools::Options {
        approval: settings.approval,
        sandbox: settings.sandbox.clone(),
        checkpoints: settings.checkpoints.clone(),
        web: settings.web,
        pass_env: settings.pass_env.clone(),
    };
    let mut tools = ruza_tools::register_with(registry, workspace, &options)
        .map_err(|error| format!("cannot register tools: {error}"))?;
    // Compile the selected backend once and share it across all registered model agents.
    let code_mode_identity = if code_mode {
        let identity = register_code_mode(registry, settings.code_mode_wasm.as_deref())?;
        tools.push("execute_js".into());
        identity
    } else {
        String::new()
    };
    let mut registered = Registered::default();
    let primary_window = settings
        .context_tokens
        .unwrap_or_else(|| context_window_tokens(&settings.model));
    let primary_budget = request_budget(primary_window, settings.max_output_tokens);
    let primary_model = default_model.clone();
    if settings.wasm_plugin_dir.is_some()
        || !settings.wasm_plugins.is_empty()
        || settings.ruza_home.is_some()
    {
        let home = match &settings.ruza_home {
            Some(home) => home.clone(),
            None => crate::config::home().unwrap_or_else(|_| workspace.root().to_path_buf()),
        };
        let (plugin_tools, plugin_notices) = crate::plugins::load_plugins(
            registry,
            workspace,
            &home,
            settings.wasm_plugin_dir.as_deref(),
            &settings.wasm_plugins,
        )?;
        tools.extend(plugin_tools);
        registered.notices.extend(plugin_notices);
    }
    let (mcp_tools, notices) = crate::mcp::connect_all(registry, mcp, settings.approval).await;
    tools.extend(mcp_tools);
    // Skills from the project first, then the user's home; each is read only when needed.
    let skill_home = match &settings.ruza_home {
        Some(home) => Some(home.clone()),
        None => crate::config::home().ok(),
    };
    let mut skill_roots = vec![workspace.root().join(".ruza").join("skills")];
    if let Some(home) = skill_home {
        skill_roots.push(home.join("skills"));
    }
    let skills = ruza_tools::skills::discover(&skill_roots);
    let skill_listing = ruza_tools::skills::instructions(&skills);
    let skill_fingerprint = skills
        .iter()
        .map(|skill| format!("{}={}", skill.name, skill.dir.display()))
        .collect::<Vec<_>>()
        .join(",");
    if let Some(tool) = ruza_tools::skills::register(registry, skills)
        .map_err(|error| format!("cannot register skills: {error}"))?
    {
        tools.push(tool);
    }
    registered.notices.extend(notices);

    let max_subagents = settings.max_subagents.clamp(1, MAX_SUBAGENTS_LIMIT);
    registry
        .set_max_concurrent_local_children(max_subagents)
        .map_err(|error| format!("cannot limit subagents: {error}"))?;
    let delegates = if settings.subagents {
        let read_only_tools: Vec<String> = ruza_tools::read_only_tool_names()
            .iter()
            .map(|name| (*name).to_owned())
            .collect();
        let tools_digest = definitions_digest(&registry.catalog(), Some(&read_only_tools));
        let mut bindings = Vec::with_capacity(2);
        for (alias, subagent_id, subagent_instructions) in [
            (
                "explorer",
                EXPLORER_AGENT_ID,
                explorer_instructions(workspace),
            ),
            (
                "reviewer",
                REVIEWER_AGENT_ID,
                reviewer_instructions(workspace),
            ),
        ] {
            let sub_fingerprint = format!(
                "{subagent_id}\n{}\n{}\n{:?}\n{}\n{}\n{}\n{}\n{tools_digest}\n{subagent_instructions}",
                primary_budget.max_input_tokens,
                model_identity(&default_model),
                settings.temperature,
                SUBAGENT_MAX_STEPS,
                MAX_CONCURRENT_TOOLS,
                settings.max_output_tokens,
                read_only_tools.join(","),
            );
            let sub_version = format!("{:016x}", fnv1a(sub_fingerprint.as_bytes()));
            let sub_def =
                AgentDefinition::new(subagent_id, sub_version.clone(), default_model.clone())
                    .with_instructions(subagent_instructions)
                    .with_tools(read_only_tools.clone())
                    .with_max_steps(SUBAGENT_MAX_STEPS)
                    .with_max_concurrent_tools(MAX_CONCURRENT_TOOLS)
                    .with_model_settings(model_settings.clone())
                    .with_context_budget(primary_budget);
            registry
                .register_agent(sub_def)
                .map_err(|error| format!("cannot register subagent {subagent_id}: {error}"))?;
            let binding = registry
                .local_delegate_binding(
                    alias,
                    &DefinitionRef {
                        kind: DefinitionKind::Agent,
                        id: subagent_id.into(),
                        version: sub_version,
                    },
                )
                .map_err(|error| format!("cannot bind subagent {subagent_id}: {error}"))?;
            bindings.push(binding);
        }
        bindings
    } else {
        Vec::new()
    };

    let mut instructions =
        main_coding_instructions(workspace, settings.web, settings.subagents, max_subagents);
    if let Some(listing) = &skill_listing {
        instructions.push_str("\n\n");
        instructions.push_str(listing);
    }
    let legacy_instructions = code_mode.then(|| {
        let mut legacy = instructions.clone();
        legacy.push_str("\n\nUse execute_js to orchestrate authorized read-only tools with JavaScript. Call tools with await tools.call(name, args), and return the final JSON value. Tool permissions are enforced by the host for every call; edits, shell commands and remote delegates are unavailable inside scripts.");
        legacy
    });
    if code_mode {
        instructions.push_str("\n\nUse execute_js to orchestrate the tools declared in its tool table with JavaScript or TypeScript. Call tools with await tools.call(name, args) or await tools.<name>(args), use Promise.all([...]) or await tools.all([...]) to fan out independent read-only calls concurrently, and return the final JSON value. Read-only tools without approval execute immediately. A tool marked require_approval: true suspends the script until its concrete tool version and arguments are approved; it does not execute before approval. Writes require host approval. The host enforces the declared tool permissions on every call; tools absent from the table are unavailable.");
    }
    let delegate_digest: String = delegates
        .iter()
        .map(|binding| format!("{}:{}", binding.alias, binding.definition_hash))
        .collect::<Vec<_>>()
        .join(",");

    let mut models = vec![(AGENT_ID.to_owned(), primary_label, default_model)];
    if !settings.offline {
        let primary_provider = settings.model.split_once('/').map(|(p, _)| p);
        for model in extra_models {
            if *model == settings.model || models.iter().any(|(_, existing, _)| existing == model) {
                continue;
            }
            let extra_provider = model.split_once('/').map(|(p, _)| p);
            let same_provider = primary_provider.is_some() && primary_provider == extra_provider;
            let extra_base_url = if same_provider {
                settings.base_url.as_deref()
            } else {
                None
            };
            let extra_api_key = if same_provider {
                settings.api_key.as_deref()
            } else {
                None
            };
            match resolve_routed_model_with_key(model, extra_base_url, extra_api_key) {
                Ok(routed) => models.push((agent_id_for(model), model.clone(), routed)),
                Err(reason) => registered
                    .notices
                    .push(format!("Model {model} is unavailable: {reason}")),
            }
        }
    }

    let mut tools_fingerprint = format!(
        "{}|skills:{skill_fingerprint}|definitions:{}",
        if code_mode {
            format!("{}|{code_mode_identity}", tools.join(","))
        } else {
            tools.join(",")
        },
        definitions_digest(&registry.catalog(), None),
    );
    if !settings.pass_env.is_empty() {
        tools_fingerprint.push_str("|env:");
        tools_fingerprint.push_str(&settings.pass_env.join(","));
    }
    if settings.subagents {
        tools_fingerprint.push_str(&format!("|subagents:{SUBAGENT_DESCRIPTIONS:?}"));
    }
    if let Some(schema) = &settings.output_schema {
        tools_fingerprint.push_str(&format!("|output:{schema}"));
    }
    // Fallbacks resolve like the session model; ones that cannot be reached are reported, not fatal.
    let mut fallbacks = Vec::new();
    if !settings.offline {
        for model in &settings.fallback_models {
            match resolve_routed_model_with_key(model, None, None) {
                Ok(routed) => fallbacks.push((model.clone(), routed)),
                Err(reason) => registered
                    .notices
                    .push(format!("Fallback model {model} is unavailable: {reason}")),
            }
        }
    }
    for (id, model, routed) in models {
        let agent_fallbacks: Vec<_> = fallbacks
            .iter()
            .filter(|(name, _)| *name != model)
            .collect();
        let fallback_identity = agent_fallbacks
            .iter()
            .map(|(_, routed)| model_identity(routed))
            .collect::<Vec<_>>()
            .join(",");
        let window = settings
            .context_tokens
            .unwrap_or_else(|| context_window_tokens(&model));
        let budget = request_budget(window, settings.max_output_tokens);
        // Retain the exact prior definition for persisted sessions while selecting one current version.
        for agent_instructions in legacy_instructions
            .iter()
            .chain(std::iter::once(&instructions))
        {
            // The version identifies everything frozen into the definition, so changing the model,
            // endpoint, temperature, tools, subagents, backend or policies registers a new version instead of
            // conflicting with stored history.
            let fingerprint = format!(
                "{}\n{}\n{}\n{}\n{}\n{}\n{:?}\n{}\n{}\n{}\n{}\n{}\n{}|{delegate_digest}\n{agent_instructions}",
                fallback_identity,
                budget.max_input_tokens,
                model_identity(&routed),
                settings.approval.as_str(),
                settings.sandbox.label(),
                settings.web,
                settings.temperature,
                settings.subagents,
                max_subagents,
                settings.max_steps,
                MAX_CONCURRENT_TOOLS,
                settings.max_output_tokens,
                tools_fingerprint,
            );
            let version = format!("{:016x}", fnv1a(fingerprint.as_bytes()));
            let mut definition = AgentDefinition::new(id.clone(), version.clone(), routed.clone())
                .with_instructions(agent_instructions.clone())
                .with_tools(tools.clone())
                .with_delegates(delegates.clone())
                .with_max_concurrent_tools(MAX_CONCURRENT_TOOLS)
                .with_max_steps(settings.max_steps)
                .with_model_settings(model_settings.clone())
                .with_context_budget(budget)
                .with_fallback_models(agent_fallbacks.iter().map(|(_, routed)| routed.clone()));
            if settings.subagents {
                for (alias, description) in SUBAGENT_DESCRIPTIONS {
                    definition = definition.with_delegate_description(alias, description);
                }
            }
            if let Some(schema) = &settings.output_schema {
                definition =
                    definition.with_structured_output(ruza::StructuredOutput::new(schema.clone()));
                definition.ruza_max_output_retries = MAX_OUTPUT_RETRIES;
            }
            registry
                .register_agent(definition)
                .map_err(|error| format!("cannot register the agent for {model}: {error}"))?;
            registry
                .register_agent_selector(
                    DefinitionRef {
                        kind: DefinitionKind::Agent,
                        id: id.clone(),
                        version: version.clone(),
                    },
                    std::iter::empty::<ModelRef>(),
                    summary_selection,
                )
                .map_err(|error| format!("cannot configure the agent for {model}: {error}"))?;
            if agent_instructions == &instructions {
                registry
                    .set_current_definition(&DefinitionRef {
                        kind: DefinitionKind::Agent,
                        id: id.clone(),
                        version,
                    })
                    .map_err(|error| format!("cannot select the agent for {model}: {error}"))?;
            }
        }
        registered.agents.push((id, model));
    }
    // Long conversations are summarized by the session's own model; the scripted offline model
    // cannot write summaries, so it keeps the plain history window.
    let compact_at = match settings.compact_at_tokens {
        Some(0) => None,
        Some(tokens) => Some(tokens),
        None => Some((primary_window / 4).clamp(8_192, 120_000)),
    };
    if !settings.offline {
        let reference = ModelRef {
            id: "ruza-session-model".into(),
            version: format!("{:016x}", fnv1a(model_identity(&primary_model).as_bytes())),
        };
        registry
            .register_model_source(reference.clone(), "session model", primary_model)
            .map_err(|error| format!("cannot register the session model source: {error}"))?;
        if let Some(compact_at) = compact_at {
            registry
                .set_conversation_compaction(
                    ruza::memory::ConversationCompactionConfig::new(reference.clone())
                        .with_compact_at_tokens(compact_at.max(1_024)),
                )
                .map_err(|error| format!("cannot configure conversation compaction: {error}"))?;
            registered.compaction = true;
        }
        if settings.titles {
            registry
                .set_thread_titles(ruza::memory::ThreadTitleConfig::new(reference))
                .map_err(|error| format!("cannot configure session titles: {error}"))?;
        }
    }
    Ok(registered)
}

/// Runs marked as summaries (the interface's `/compact`) get no tools, so a summary can only
/// write text; every other run keeps the agent's full tool set.
fn summary_selection(context: &serde_json::Value) -> ruza::Result<AgentSelection> {
    let summary = context
        .get(ruza_tui::app::PURPOSE_CONTEXT_KEY)
        .and_then(serde_json::Value::as_str)
        == Some(ruza_tui::app::SUMMARY_PURPOSE);
    Ok(AgentSelection {
        model: None,
        tools: summary.then(Vec::new),
    })
}

/// Creates the missing directories so that only this user can enter them.
fn create_private(path: &Path) -> std::io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.recursive(true).create(path)
}

/// A running in-process server and the client connected to it.
pub struct LocalServer {
    pub client: ApiClient,
    runtime: Arc<Runtime>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<std::io::Result<()>>,
}

impl LocalServer {
    pub async fn start(database: &Path, registry: Registry) -> Result<Self, String> {
        if let Some(parent) = database.parent() {
            create_private(parent)
                .map_err(|error| format!("cannot create {}: {error}", parent.display()))?;
        }
        let runtime = Runtime::open(database, registry).await.map_err(|error| {
            format!(
                "cannot open sessions at {}: {error}\nIf another ruza is running in this project, close it or connect to it with --server.",
                database.display()
            )
        })?;
        Self::serve(runtime).await
    }

    async fn serve(runtime: Runtime) -> Result<Self, String> {
        let runtime = Arc::new(runtime);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|error| format!("cannot listen on loopback: {error}"))?;
        let address = listener
            .local_addr()
            .map_err(|error| format!("cannot read the local address: {error}"))?;
        let token = format!(
            "{}{}",
            uuid::Uuid::new_v4().simple(),
            uuid::Uuid::new_v4().simple()
        );
        let config = ruza_server::ServerConfig {
            token: Some(token.clone()),
            ..Default::default()
        };
        let (stop, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(ruza_server::serve_with_shutdown(
            listener,
            runtime.clone(),
            config,
            async move {
                let _ = stopped.await;
            },
        ));
        let client = ApiClient::new(ConnectionConfig {
            base_url: format!("http://{address}"),
            token,
        })
        .map_err(|error| format!("cannot create the client: {error}"))?;
        Ok(Self {
            client,
            runtime,
            stop,
            task,
        })
    }

    /// Starts an in-process loopback server with an empty registry for fast, keyless session
    /// inspection and administration.
    pub async fn start_admin(database: &Path) -> Result<Self, String> {
        if let Some(parent) = database.parent() {
            create_private(parent)
                .map_err(|error| format!("cannot create {}: {error}", parent.display()))?;
        }
        let runtime = Runtime::open_admin(database).await.map_err(|error| {
            format!(
                "cannot open sessions at {}: {error}\nIf another ruza is running in this project, close it or connect to it with --server.",
                database.display()
            )
        })?;
        Self::serve(runtime).await
    }

    /// Stops the server and waits for in-flight work to settle. Runs waiting for approval stay
    /// durable and can be resumed later.
    pub async fn shutdown(self) {
        let _ = self.stop.send(());
        let _ = self.task.await;
        let _ = self.runtime.shutdown(Duration::from_secs(10)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tool_described_in_other_words_changes_the_digest() {
        let digest = |description: &str, only: Option<&[String]>| {
            let mut registry = Registry::new();
            for id in ["a", "b"] {
                registry
                    .register_tool::<serde_json::Value, serde_json::Value, _>(
                        id,
                        "1",
                        false,
                        |_, input| Ok(input),
                    )
                    .unwrap();
            }
            registry.describe_tool("a", "1", description).unwrap();
            definitions_digest(&registry.catalog(), only)
        };
        assert_eq!(digest("Reads.", None), digest("Reads.", None));
        assert_ne!(digest("Reads.", None), digest("Reads a file.", None));
        let only = ["b".to_owned()];
        assert_eq!(
            digest("Reads.", Some(&only)),
            digest("Writes.", Some(&only))
        );
    }

    #[cfg(feature = "code-mode-wasm")]
    #[tokio::test]
    #[ignore = "requires RUZA_TEST_CODE_MODE_WASM_COMPONENT pointing to a built component"]
    async fn wasm_selection_is_implicit_and_fingerprints_content_instead_of_paths() {
        let component = std::env::var_os("RUZA_TEST_CODE_MODE_WASM_COMPONENT").unwrap();
        let dir = tempfile::tempdir().unwrap();
        let workspace = Workspace::new(dir.path()).unwrap();
        let first = dir.path().join("first.wasm");
        let second = dir.path().join("second.wasm");
        std::fs::copy(&component, &first).unwrap();
        std::fs::copy(&first, &second).unwrap();
        let mut settings = AgentSettings::new("unused", ApprovalPolicy::OnRequest);
        settings.offline = true;
        settings.subagents = false;
        settings.code_mode_wasm = Some(first);
        let mut first_registry = Registry::new();
        register_coding_agents(
            &mut first_registry,
            &workspace,
            &settings,
            &[],
            &Default::default(),
        )
        .await
        .unwrap();
        settings.code_mode_wasm = Some(second);
        let mut second_registry = Registry::new();
        register_coding_agents(
            &mut second_registry,
            &workspace,
            &settings,
            &[],
            &Default::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            first_registry.catalog().agents[0].version,
            second_registry.catalog().agents[0].version
        );
        assert!(
            first_registry
                .catalog()
                .tools
                .iter()
                .any(|tool| tool.id == "execute_js")
        );
        settings.code_mode_wasm = None;
        settings.code_mode = true;
        let mut quickjs_registry = Registry::new();
        register_coding_agents(
            &mut quickjs_registry,
            &workspace,
            &settings,
            &[],
            &Default::default(),
        )
        .await
        .unwrap();
        assert_ne!(
            first_registry.catalog().agents[0].version,
            quickjs_registry.catalog().agents[0].version
        );
    }

    #[cfg(feature = "code-mode")]
    #[tokio::test]
    async fn code_mode_is_opt_in_and_changes_the_frozen_agent_version() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = Workspace::new(dir.path()).unwrap();
        let mut settings = AgentSettings::new("unused", ApprovalPolicy::OnRequest);
        settings.offline = true;
        settings.subagents = false;
        let mut default_registry = Registry::new();
        register_coding_agents(
            &mut default_registry,
            &workspace,
            &settings,
            &[],
            &Default::default(),
        )
        .await
        .unwrap();
        assert!(
            !default_registry
                .catalog()
                .tools
                .iter()
                .any(|tool| tool.id == "execute_js")
        );
        let default_version = default_registry.catalog().agents[0].version.clone();
        settings.code_mode = true;
        let mut enabled = Registry::new();
        register_coding_agents(
            &mut enabled,
            &workspace,
            &settings,
            &[],
            &Default::default(),
        )
        .await
        .unwrap();
        let catalog = enabled.catalog();
        let wrapper = catalog
            .tools
            .iter()
            .find(|tool| tool.id == "execute_js")
            .unwrap();
        assert_eq!(wrapper.version, "1");
        assert_eq!(wrapper.require_approval, Some(false));
        assert_ne!(catalog.agents[0].version, default_version);
        assert_eq!(catalog.agents.len(), 1);
        let current = catalog.agents[0].version.clone();
        let database = dir.path().join("legacy.db");
        let runtime = Runtime::open(&database, enabled).await.unwrap();
        let versions = runtime
            .list_definition_versions(DefinitionKind::Agent, AGENT_ID)
            .await
            .unwrap();
        assert_eq!(versions.len(), 2);
        let legacy = versions
            .iter()
            .find(|version| version.version != current)
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let request = ruza::StartRun::new(
            "legacy-session",
            thread.id,
            ruza::Target {
                kind: ruza::TargetKind::Agent,
                id: AGENT_ID.into(),
                version: Some(legacy.version.clone()),
            },
            json!("hello"),
        );
        let run = runtime.start(request.clone()).await.unwrap();
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
        drop(runtime);
        let mut reopened = Registry::new();
        register_coding_agents(
            &mut reopened,
            &workspace,
            &settings,
            &[],
            &Default::default(),
        )
        .await
        .unwrap();
        assert_eq!(reopened.catalog().agents[0].version, current);
        let runtime = Runtime::open(&database, reopened).await.unwrap();
        let replay = runtime.start(request).await.unwrap();
        assert_eq!(replay.id, run.id);
        assert_eq!(replay.target, run.target);
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    #[cfg(not(feature = "code-mode"))]
    #[test]
    fn code_mode_requires_the_build_feature() {
        assert!(validate_code_mode(false).is_ok());
        assert!(
            validate_code_mode(true)
                .unwrap_err()
                .contains("--features code-mode")
        );
    }

    #[tokio::test]
    async fn rejects_unknown_providers() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = Workspace::new(dir.path()).unwrap();
        let mut registry = Registry::new();
        let settings = AgentSettings::new("acme/x", ApprovalPolicy::OnRequest);
        let Err(error) = register_coding_agents(
            &mut registry,
            &workspace,
            &settings,
            &[],
            &Default::default(),
        )
        .await
        else {
            panic!("unknown providers must be rejected");
        };
        assert!(error.contains("unsupported model"), "{error}");
    }

    #[tokio::test]
    async fn summary_runs_cannot_call_tools_that_ordinary_runs_can() {
        use ruza::{RunStatus, StartRun, Target, TargetKind};

        async fn finish(runtime: &Runtime, run_id: &ruza::RunId) -> ruza::Run {
            tokio::time::timeout(Duration::from_secs(20), async {
                loop {
                    let run = runtime.get_run(run_id).await.unwrap();
                    if !matches!(run.status, RunStatus::Waiting | RunStatus::Running) {
                        return run;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap()
        }

        async fn count(runtime: &Runtime, run_id: &ruza::RunId, event_type: &str) -> usize {
            let page = runtime.events(run_id, 0, 500).await.unwrap();
            page.events
                .iter()
                .filter(|event| event.event_type == event_type)
                .count()
        }

        let dir = tempfile::tempdir().unwrap();
        let workspace = Workspace::new(dir.path()).unwrap();
        // The offline model starts every run with an approval-free `list_dir` call.
        let mut settings = AgentSettings::new("unused", ApprovalPolicy::OnRequest);
        settings.offline = true;
        settings.subagents = false;
        let mut registry = Registry::new();
        register_coding_agents(
            &mut registry,
            &workspace,
            &settings,
            &[],
            &Default::default(),
        )
        .await
        .unwrap();
        let data = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(data.path().join("sessions.sqlite"), registry)
            .await
            .unwrap();

        let ordinary_thread = runtime.create_thread(None, None).await.unwrap();
        let ordinary = runtime
            .start(StartRun::new(
                "ordinary",
                &ordinary_thread.id,
                Target::new(TargetKind::Agent, AGENT_ID),
                json!("look around"),
            ))
            .await
            .unwrap();
        let ordinary = finish(&runtime, &ordinary.id).await;
        assert_eq!(ordinary.status, RunStatus::Success, "{ordinary:?}");
        assert_eq!(count(&runtime, &ordinary.id, "tool-result").await, 1);

        let summary_thread = runtime.create_thread(None, None).await.unwrap();
        let summary = runtime
            .start(
                StartRun::new(
                    "summary",
                    &summary_thread.id,
                    Target::new(TargetKind::Agent, AGENT_ID),
                    json!(ruza_tui::app::COMPACT_PROMPT),
                )
                .with_request_context(json!({
                    ruza_tui::app::PURPOSE_CONTEXT_KEY: ruza_tui::app::SUMMARY_PURPOSE,
                })),
            )
            .await
            .unwrap();
        let summary = finish(&runtime, &summary.id).await;
        // The call is refused, and the model still gets to write its summary.
        assert_eq!(summary.status, RunStatus::Success, "{summary:?}");
        assert_eq!(count(&runtime, &summary.id, "tool-call").await, 0);
        assert_eq!(count(&runtime, &summary.id, "tool-result").await, 0);
        assert_eq!(count(&runtime, &summary.id, "ruza-tool-invalid").await, 1);
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    }

    #[test]
    fn extra_model_ids_are_readable() {
        assert_eq!(
            agent_id_for("anthropic/claude-sonnet-4-5"),
            "ruza-anthropic-claude-sonnet-4-5"
        );
        assert_eq!(agent_id_for("openai/GPT-5"), "ruza-openai-gpt-5");
    }

    #[test]
    fn supports_all_providers_and_keyless_local_models() {
        for provider in SUPPORTED_PROVIDERS {
            assert!(
                key_variable(provider).is_some(),
                "missing key variable for {provider}"
            );
        }
        assert!(resolve_routed_model_with_key("ollama/qwen3", None, None).is_ok());
        assert!(
            resolve_routed_model_with_key(
                "openai-compatible/llama",
                Some("http://127.0.0.1:8080/v1"),
                None,
            )
            .is_ok()
        );
        assert!(
            resolve_routed_model_with_key(
                "openai-compatible/gpt-4o",
                Some("https://gateway.example/v1"),
                Some("sk-inline-test"),
            )
            .is_ok()
        );
    }

    #[tokio::test]
    async fn registers_specialist_subagents_by_default_and_respects_disable_flag() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = Workspace::new(dir.path()).unwrap();

        let mut with_subagents = Registry::new();
        let mut settings = AgentSettings::new("ollama/qwen3", ApprovalPolicy::OnRequest);
        settings.temperature = Some(0.1);
        let registered = register_coding_agents(
            &mut with_subagents,
            &workspace,
            &settings,
            &[],
            &Default::default(),
        )
        .await
        .unwrap();
        assert_eq!(registered.agents.len(), 1);
        assert_eq!(registered.agents[0].0, AGENT_ID);
        let agent_ids: Vec<_> = with_subagents
            .catalog()
            .agents
            .into_iter()
            .map(|agent| agent.id)
            .collect();
        assert!(agent_ids.iter().any(|id| id == AGENT_ID));
        assert!(agent_ids.iter().any(|id| id == EXPLORER_AGENT_ID));
        assert!(agent_ids.iter().any(|id| id == REVIEWER_AGENT_ID));

        let mut without_subagents = Registry::new();
        settings.subagents = false;
        register_coding_agents(
            &mut without_subagents,
            &workspace,
            &settings,
            &[],
            &Default::default(),
        )
        .await
        .unwrap();
        let agent_ids: Vec<_> = without_subagents
            .catalog()
            .agents
            .into_iter()
            .map(|agent| agent.id)
            .collect();
        assert_eq!(agent_ids, vec![AGENT_ID.to_owned()]);
    }
}
