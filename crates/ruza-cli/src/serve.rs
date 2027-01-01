//! `ruza serve` and `ruza mcp`: expose a runtime over `/v1` HTTP/WS or MCP stdio.

use clap::{Args, ValueEnum};
use ruza::{
    AgentDefinition, AgentModel, ModelRouterConfig, Registry, Runtime, ScriptedTurn, Workflow,
    WorkflowNode,
};
use ruza_server::{ServerConfig, WebhookBinding, default_bind, serve};
use serde_json::json;
use std::{net::SocketAddr, path::PathBuf, sync::Arc};
use tokio::net::TcpListener;

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
struct ToolRequest {
    text: String,
}

#[derive(Clone, Copy, ValueEnum)]
pub enum Region {
    Global,
    China,
}

#[derive(Args)]
pub struct McpArgs {
    /// SQLite workspace database.
    #[arg(long, default_value = "ruza.db")]
    pub database: PathBuf,
    /// Workflow IDs exposed over MCP stdio; repeatable.
    #[arg(long = "workflow")]
    pub workflows: Vec<String>,
    /// Non-interactive agent IDs exposed over MCP stdio; repeatable.
    #[arg(long = "mcp-agent", visible_alias = "agent")]
    pub mcp_agents: Vec<String>,
    /// Also register the coding agents (`ruza`, `ruza-explorer`, `ruza-reviewer`) with this model.
    #[arg(long, env = "RUZA_MODEL")]
    pub model: Option<String>,
    /// Custom base URL for the model provider endpoint.
    #[arg(long, env = "RUZA_BASE_URL")]
    pub base_url: Option<String>,
    /// Project directory for coding agents exposed over MCP.
    #[arg(long = "cd", short = 'C', default_value = ".")]
    pub workspace: PathBuf,
    /// Approval policy for coding agents (`full-auto` required when exporting `ruza`).
    #[arg(long, default_value = "full-auto")]
    pub approval: String,
    /// Use the built-in offline scripted model without any API key.
    #[arg(long)]
    pub offline: bool,
}

#[derive(Args)]
pub struct ServeArgs {
    /// Register execute_js@1 for declared tools with approval-gated JavaScript writes.
    #[arg(long)]
    pub code_mode: bool,
    /// Run Code Mode with an explicitly selected WebAssembly component.
    #[arg(long, value_name = "COMPONENT")]
    pub code_mode_wasm: Option<PathBuf>,
    /// Directory containing WebAssembly plugin manifests (`*.toml`) to register as tools.
    #[arg(long, value_name = "DIR")]
    pub wasm_plugin_dir: Option<PathBuf>,
    /// SQLite workspace database.
    #[arg(long, default_value = "ruza.db")]
    pub database: PathBuf,
    /// Address to listen on; non-loopback addresses require `--token-env`.
    #[arg(long, default_value_t = default_bind())]
    pub bind: SocketAddr,
    /// Environment variable holding the bearer token clients must send.
    #[arg(long)]
    pub token_env: Option<String>,
    /// JSON file naming people with tokens of their own, who see only their own sessions.
    #[arg(long, value_name = "FILE", requires = "token_env")]
    pub users: Option<PathBuf>,
    /// JSON file containing webhook bindings.
    #[arg(long)]
    pub webhooks: Option<PathBuf>,
    /// Origin allowed to call the API from a browser.
    #[arg(long)]
    pub allowed_origin: Option<String>,
    /// Directory of static files served next to the API.
    #[arg(long)]
    pub assets: Option<PathBuf>,
    /// Persist extractive observational memory for agent conversations.
    #[arg(long, conflicts_with_all = ["observation_model", "reflection_model"])]
    pub observation_memory: bool,
    /// Exact registered model ID@VERSION used to generate semantic observations.
    #[arg(long, value_parser = parse_model_reference)]
    pub observation_model: Option<ruza::ModelRef>,
    /// Exact model ID@VERSION used for reflections; defaults to the observation model.
    #[arg(long, requires = "observation_model", value_parser = parse_model_reference)]
    pub reflection_model: Option<ruza::ModelRef>,
    /// Register a background launch tool as TOOL=WORKFLOW@VERSION; repeatable. Agents must explicitly select the tool.
    #[arg(long = "background-workflow", value_parser = parse_background_workflow)]
    pub background_workflows: Vec<BackgroundWorkflow>,
    /// Strict JSON file of pinned remote background Agent launch tools; Agents must explicitly select each tool.
    #[cfg(feature = "iroh")]
    #[arg(long, requires = "iroh")]
    pub background_agents: Option<PathBuf>,
    /// Also serve the coding agent with this model (`provider/model`) on the `--cd` directory.
    #[arg(long, env = "RUZA_MODEL")]
    pub model: Option<String>,
    /// Custom base URL for the model provider endpoint.
    #[arg(long, env = "RUZA_BASE_URL")]
    pub base_url: Option<String>,
    /// Project directory the coding agent may read and change.
    #[arg(long = "cd", default_value = ".")]
    pub workspace: PathBuf,
    /// Approval policy of the coding agent: on-request, auto-edit or full-auto.
    #[arg(long, default_value = "on-request")]
    pub approval: String,
    /// Strict JSON file of agents offered to other agents over A2A at `/a2a/<agent>`, with the
    /// clients that may call them.
    #[arg(long)]
    pub a2a: Option<PathBuf>,
    /// JSON file that connects an agent to a bot on Feishu or Lark.
    #[cfg(feature = "feishu")]
    #[arg(long, value_name = "FILE")]
    pub feishu: Option<PathBuf>,
    /// Workflow IDs exposed over MCP HTTP at `/mcp`; repeatable.
    #[cfg(feature = "mcp")]
    #[arg(long = "mcp-workflow")]
    pub mcp_workflows: Vec<String>,
    /// Non-interactive agent IDs exposed over MCP HTTP at `/mcp`; repeatable.
    #[cfg(feature = "mcp")]
    #[arg(long = "mcp-agent")]
    pub mcp_agents: Vec<String>,
    /// Also accept peer-authenticated QUIC connections over iroh (requires `--token-env` and `--iroh-allow`).
    #[cfg(feature = "iroh")]
    #[arg(long)]
    pub iroh: bool,
    /// Identity key path; defaults to the database path with `.iroh.key` appended.
    #[cfg(feature = "iroh")]
    #[arg(long, requires = "iroh")]
    pub iroh_key: Option<PathBuf>,
    /// Endpoint IDs allowed to reach the HTTP API over iroh (see `ruza iroh-id`); repeatable.
    #[cfg(feature = "iroh")]
    #[arg(long, requires = "iroh")]
    pub iroh_allow: Vec<String>,
    /// Custom iroh relay server instead of the public default relays.
    #[cfg(feature = "iroh")]
    #[arg(long, requires = "iroh")]
    pub iroh_relay_url: Option<String>,
    /// Export an exact agent version as ID@VERSION; grants describe, submit, query, observe and cancel. Repeatable.
    #[cfg(feature = "iroh")]
    #[arg(long, requires_all = ["iroh", "agent_allow"], value_parser = parse_agent_reference)]
    pub agent_export: Vec<ruza::DefinitionRef>,
    /// Public keys allowed to use exported agents; independent of the HTTP allowlist. Repeatable.
    #[cfg(feature = "iroh")]
    #[arg(long, requires_all = ["iroh", "agent_export"])]
    pub agent_allow: Vec<iroh::EndpointId>,
    /// Print self-contained `ruza-ticket-v1:...` pairing ticket(s) on startup.
    #[cfg(feature = "iroh")]
    #[arg(long, requires = "iroh")]
    pub print_ticket: bool,
    /// Directory exposed for peer-authenticated workspace bundle sync over `ruza/v1/sync`.
    #[cfg(feature = "iroh")]
    #[arg(long, requires_all = ["iroh", "iroh_sync_allow"])]
    pub iroh_sync_dir: Option<PathBuf>,
    /// Public keys allowed to sync files with `--iroh-sync-dir`; repeatable.
    #[cfg(feature = "iroh")]
    #[arg(long, requires_all = ["iroh", "iroh_sync_dir"])]
    pub iroh_sync_allow: Vec<iroh::EndpointId>,
    /// Allow authorized sync peers to push (write) files into `--iroh-sync-dir` (default pull-only).
    #[cfg(feature = "iroh")]
    #[arg(long, requires = "iroh_sync_dir")]
    pub iroh_sync_write: bool,
    /// OpenTelemetry OTLP/HTTP endpoint that receives run traces.
    #[cfg(feature = "otel")]
    #[arg(long, env = "RUZA_OTLP_ENDPOINT")]
    pub otlp_endpoint: Option<String>,
    /// Serve a sample assistant agent with ID `openai` on this model (needs OPENAI_API_KEY).
    #[arg(long, env = "RUZA_OPENAI_MODEL")]
    pub openai_model: Option<String>,
    /// OpenAI embedding model for the document and retrieval endpoints (needs OPENAI_API_KEY).
    #[arg(long, env = "RUZA_OPENAI_EMBEDDING_MODEL")]
    pub openai_embedding_model: Option<String>,
    /// Serve a sample assistant agent with ID `anthropic` on this model (needs ANTHROPIC_API_KEY).
    #[arg(long, env = "RUZA_ANTHROPIC_MODEL")]
    pub anthropic_model: Option<String>,
    /// Serve a sample assistant agent with ID `gemini` on this model (needs GEMINI_API_KEY).
    #[arg(long, env = "RUZA_GEMINI_MODEL")]
    pub gemini_model: Option<String>,
    /// Serve a sample assistant agent with ID `deepseek` on this model (needs DEEPSEEK_API_KEY).
    #[arg(long, env = "RUZA_DEEPSEEK_MODEL")]
    pub deepseek_model: Option<String>,
    /// Serve a sample assistant agent with ID `openrouter` on this model (needs OPENROUTER_API_KEY).
    #[arg(long, env = "RUZA_OPENROUTER_MODEL")]
    pub openrouter_model: Option<String>,
    /// Serve a sample assistant agent with ID `ollama` on this local model (no API key).
    #[arg(long, env = "RUZA_OLLAMA_MODEL")]
    pub ollama_model: Option<String>,
    /// Serve a sample assistant agent with ID `minimax` on this model (needs MINIMAX_API_KEY).
    #[arg(long, env = "RUZA_MINIMAX_MODEL")]
    pub minimax_model: Option<String>,
    /// MiniMax API region for `--minimax-model`.
    #[arg(long, value_enum, default_value = "global")]
    pub minimax_region: Region,
    /// Output token limit per model call for the sample assistant agents.
    #[arg(long, default_value_t = 1024)]
    pub max_output_tokens: u64,
}

type BoxError = Box<dyn std::error::Error>;

pub async fn mcp(args: McpArgs) -> Result<(), BoxError> {
    #[cfg(feature = "mcp")]
    {
        if args.workflows.is_empty() && args.mcp_agents.is_empty() {
            return Err("pass at least one --workflow or --mcp-agent".into());
        }
        let mut registry = sample_registry()?;
        if args.model.is_some() || args.offline {
            let approval = ruza_tools::ApprovalPolicy::parse(&args.approval)
                .ok_or("--approval must be on-request, auto-edit or full-auto")?;
            let workspace = ruza_tools::Workspace::new(&args.workspace).map_err(|error| {
                format!(
                    "cannot use {} as workspace: {error}",
                    args.workspace.display()
                )
            })?;
            let mut settings = crate::local::AgentSettings::new(
                args.model
                    .clone()
                    .unwrap_or_else(|| crate::local::OFFLINE_MODEL_ID.to_owned()),
                approval,
            );
            settings.base_url = args.base_url.clone();
            settings.offline = args.offline;
            crate::local::register_coding_agents(
                &mut registry,
                &workspace,
                &settings,
                &[],
                &Default::default(),
            )
            .await?;
        }
        let runtime = Runtime::open(args.database, registry).await?;
        let server = ruza::mcp::McpServer::with_agents_and_workflows(
            runtime.clone(),
            &args.workflows,
            &args.mcp_agents,
            std::time::Duration::from_secs(30),
        )?;
        let result = server.serve_stdio().await;
        let shutdown = runtime.shutdown(std::time::Duration::from_secs(10)).await;
        result?;
        shutdown?;
        Ok(())
    }
    #[cfg(not(feature = "mcp"))]
    {
        let _ = args;
        Err("this build does not include MCP support".into())
    }
}

pub async fn run(args: ServeArgs) -> Result<(), BoxError> {
    crate::local::validate_code_mode_selection(args.code_mode, args.code_mode_wasm.as_deref())?;
    let code_mode = args.code_mode || args.code_mode_wasm.is_some();
    let token = args
        .token_env
        .as_ref()
        .map(|name| {
            std::env::var(name).map_err(|_| format!("environment variable {name} is not set"))
        })
        .transpose()?;
    if token.as_deref() == Some("") {
        return Err("the access token must not be empty".into());
    }
    let users = match &args.users {
        Some(path) => {
            let data = std::fs::read(path)
                .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
            parse_users(&data, |name| std::env::var(name).ok())?
        }
        None => Vec::new(),
    };
    let webhooks = match &args.webhooks {
        Some(path) => {
            let data = std::fs::read(path).map_err(|_| "cannot read webhook configuration")?;
            parse_webhooks(&data, |name| std::env::var(name).ok())?
        }
        None => Vec::new(),
    };
    if args.max_output_tokens == 0 {
        return Err("--max-output-tokens must be greater than zero".into());
    }
    let mut registry = sample_registry()?;
    #[cfg(feature = "iroh")]
    if let Some(path) = &args.background_agents {
        let data = std::fs::read(path).map_err(|_| "cannot read background Agent configuration")?;
        for entry in crate::background_agents::parse(&data)? {
            registry.register_background_agent(
                &entry.tool_id,
                &entry.tool_version,
                entry.binding,
            )?;
        }
    }
    for binding in &args.background_workflows {
        registry.register_background_workflow(
            &binding.tool,
            &binding.workflow.version,
            binding.workflow.clone(),
        )?;
    }
    register_sample_agent(&mut registry, args.max_output_tokens)?;
    if args.observation_memory {
        registry.set_observation_memory(ruza::memory::ObservationMemoryConfig::default())?;
    }
    if let Some(model) = &args.model {
        let approval = ruza_tools::ApprovalPolicy::parse(&args.approval)
            .ok_or("--approval must be on-request, auto-edit or full-auto")?;
        let workspace = ruza_tools::Workspace::new(&args.workspace).map_err(|error| {
            format!(
                "cannot use {} as workspace: {error}",
                args.workspace.display()
            )
        })?;
        let mut settings = crate::local::AgentSettings::new(model.clone(), approval);
        settings.base_url = args.base_url.clone();
        settings.code_mode = code_mode;
        settings.code_mode_wasm = args.code_mode_wasm.clone();
        settings.wasm_plugin_dir = args.wasm_plugin_dir.clone();
        crate::local::register_coding_agents(
            &mut registry,
            &workspace,
            &settings,
            &[],
            &Default::default(),
        )
        .await?;
    }
    if args.model.is_none()
        && let Some(plugin_dir) = args.wasm_plugin_dir.as_deref()
    {
        let workspace = ruza_tools::Workspace::new(&args.workspace).map_err(|error| {
            format!(
                "cannot use {} as workspace: {error}",
                args.workspace.display()
            )
        })?;
        let home = crate::config::home().unwrap_or_else(|_| workspace.root().to_path_buf());
        let _ = crate::plugins::load_plugins(
            &mut registry,
            &workspace,
            &home,
            Some(plugin_dir),
            &Default::default(),
        )?;
    }
    if code_mode && args.model.is_none() {
        crate::local::register_code_mode(&mut registry, args.code_mode_wasm.as_deref())?;
    }
    for (id, model, required_key) in [
        ("openai", &args.openai_model, Some("OPENAI_API_KEY")),
        (
            "anthropic",
            &args.anthropic_model,
            Some("ANTHROPIC_API_KEY"),
        ),
        ("gemini", &args.gemini_model, Some("GEMINI_API_KEY")),
        ("deepseek", &args.deepseek_model, Some("DEEPSEEK_API_KEY")),
        (
            "openrouter",
            &args.openrouter_model,
            Some("OPENROUTER_API_KEY"),
        ),
        ("ollama", &args.ollama_model, None),
        ("minimax", &args.minimax_model, Some("MINIMAX_API_KEY")),
    ] {
        let Some(model) = model else { continue };
        if model.trim().is_empty() {
            return Err(format!("the {id} model name must not be empty").into());
        }
        // MiniMax regions are distinguished by provider ID (`minimax` / `minimax-cn`).
        let provider = match (id, args.minimax_region) {
            ("minimax", Region::China) => "minimax-cn",
            (other, _) => other,
        };
        let mut router = ModelRouterConfig::new(format!("{provider}/{model}"));
        if let Some(key_name) = required_key {
            let api_key = std::env::var(key_name)
                .map_err(|_| format!("environment variable {key_name} is not set"))?;
            if api_key.is_empty() {
                return Err(format!("environment variable {key_name} must not be empty").into());
            }
            router = router.with_api_key(api_key);
        } else if let Ok(api_key) = std::env::var("OLLAMA_API_KEY")
            && !api_key.is_empty()
        {
            router = router.with_api_key(api_key);
        }
        if let Some(base_url) = args
            .base_url
            .as_deref()
            .map(str::trim)
            .filter(|url| !url.is_empty())
        {
            router = router.with_base_url(base_url);
        }
        let model = AgentModel::Router(router);
        #[cfg(feature = "mcp")]
        let mcp_exported = args.mcp_agents.iter().any(|agent| agent == id);
        #[cfg(not(feature = "mcp"))]
        let mcp_exported = false;
        let (version, tools): (&str, &[&str]) = if mcp_exported {
            ("1-mcp", &[])
        } else {
            ("1", &["confirm_request"])
        };
        // `register_agent` automatically registers the matching `ModelRef { id, version }` source.
        registry.register_agent(
            AgentDefinition::new(id, version, model)
                .with_instructions("You are a helpful assistant.")
                .with_tools(tools.iter().copied())
                .with_limits(8, 120_000, args.max_output_tokens),
        )?;
    }
    let embedder = match &args.openai_embedding_model {
        Some(model_id) => {
            if model_id.trim().is_empty() {
                return Err("the embedding model name must not be empty".into());
            }
            let api_key = std::env::var("OPENAI_API_KEY")
                .map_err(|_| "environment variable OPENAI_API_KEY is not set")?;
            if api_key.is_empty() {
                return Err("environment variable OPENAI_API_KEY must not be empty".into());
            }
            let model = rig_core::providers::openai::OpenAI::new(api_key)
                .embedding(model_id.clone(), None)
                .erase();
            // Keep the identifier given on the command line: it is stored with vector documents and
            // changing it would invalidate existing indexes.
            Some(Arc::new(ruza::retrieval::ModelEmbedder::from_rig(
                model_id.clone(),
                model,
            )) as Arc<dyn ruza::retrieval::Embedder>)
        }
        None => None,
    };
    #[cfg(feature = "iroh")]
    let mut transport = if args.iroh {
        if token.as_deref().is_none_or(str::is_empty) || args.iroh_allow.is_empty() {
            return Err("iroh requires a non-empty token and an allowlist".into());
        }
        let allowlist = args
            .iroh_allow
            .iter()
            .map(|id| id.parse())
            .collect::<Result<Vec<iroh::EndpointId>, _>>()?;
        let path = args.iroh_key.clone().unwrap_or_else(|| {
            let mut path = args.database.as_os_str().to_os_string();
            path.push(".iroh.key");
            PathBuf::from(path)
        });
        let key = ruza_server::iroh::key::load_or_create(&path)?;
        let mut builder = iroh::Endpoint::builder(iroh::endpoint::presets::N0).secret_key(key);
        if let Some(url) = &args.iroh_relay_url {
            let url: iroh::RelayUrl = url.parse()?;
            builder = builder.relay_mode(iroh::RelayMode::Custom(iroh::RelayMap::from(url)));
        }
        let endpoint = builder.bind().await?;
        tracing::info!(target: "ruza_server", endpoint_id = %endpoint.id(), "experimental iroh transport started");
        Some(ruza_server::IrohTransport::new(endpoint, allowlist)?)
    } else {
        None
    };
    let mut providers = ruza_server::providers::ProviderStore::open(
        ruza_server::providers::ProviderStore::default_path(&args.database),
    )?;
    providers.register(&mut registry)?;
    if let Some(observer_model) = args.observation_model {
        let reflector_model = args
            .reflection_model
            .unwrap_or_else(|| observer_model.clone());
        registry.set_semantic_observation_memory(ruza::memory::SemanticObservationConfig {
            observer_model,
            reflector_model,
            limits: Default::default(),
            scope: Default::default(),
        })?;
    }
    #[cfg(feature = "feishu")]
    let feishu = match &args.feishu {
        Some(path) => {
            let data = std::fs::read(path)
                .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
            let (channel, feishu) = parse_feishu(&data, |name| std::env::var(name).ok())?;
            let agents = registry.catalog().agents;
            if !agents.iter().any(|agent| agent.id == channel.target.id) {
                return Err(format!(
                    "the Feishu file names the agent {}, which is not served here",
                    channel.target.id
                )
                .into());
            }
            let name = channel.name.clone();
            registry.register_channel(channel, Arc::new(feishu.clone()))?;
            Some((name, feishu))
        }
        None => None,
    };
    let runtime = Arc::new(Runtime::open(&args.database, registry).await?);
    #[cfg(feature = "iroh")]
    if let Some(node) = &transport {
        // Share the durable host identity for outbound calls, even without exported agents.
        runtime
            .set_delegation_transport(Arc::new(ruza::network::AgentClient::new(
                node.endpoint().clone(),
            )))
            .await?;
    }
    providers.activate_all(&runtime).await?;
    #[cfg(feature = "iroh")]
    if let Some(mut node) = transport.take() {
        if !args.agent_export.is_empty() {
            let mut grants = Vec::new();
            for agent in &args.agent_export {
                // Verify at startup that the exact version exists; never export `current` or the whole catalog implicitly.
                runtime.describe_agent(agent).await?;
                for peer in &args.agent_allow {
                    grants.push(ruza::network::AgentGrant {
                        peer: *peer,
                        agent: agent.clone(),
                        verbs: vec![
                            ruza::network::AgentVerb::Describe,
                            ruza::network::AgentVerb::Submit,
                            ruza::network::AgentVerb::Query,
                            ruza::network::AgentVerb::Observe,
                            ruza::network::AgentVerb::Cancel,
                        ],
                    });
                }
            }
            let handler =
                ruza::network::AgentProtocol::new(runtime.clone(), node.endpoint(), grants).await?;
            node = node.with_agent_handler(handler)?;
        }
        if let Some(sync_dir) = &args.iroh_sync_dir {
            let verbs = if args.iroh_sync_write {
                vec![ruza::network::SyncVerb::Pull, ruza::network::SyncVerb::Push]
            } else {
                vec![ruza::network::SyncVerb::Pull]
            };
            let grants = args
                .iroh_sync_allow
                .iter()
                .map(|peer| ruza::network::SyncGrant {
                    peer: *peer,
                    verbs: verbs.clone(),
                })
                .collect();
            let sync =
                ruza::network::WorkspaceSyncProtocol::new(sync_dir, node.endpoint(), grants)?;
            node = node.with_sync_handler(sync)?;
        }
        if args.print_ticket {
            let addr = node.endpoint().addr();
            let direct: Vec<_> = addr.ip_addrs().copied().collect();
            let relay = addr.relay_urls().next().cloned();
            let base =
                ruza::network::PairingTicket::for_endpoint(node.endpoint().id(), direct, relay);
            println!("ticket: {}", base.encode()?);
            for agent in &args.agent_export {
                let desc = runtime.describe_agent(agent).await?;
                let pinned = base.clone().with_agent_description(desc);
                println!(
                    "agent-ticket {}@{}: {}",
                    agent.id,
                    agent.version,
                    pinned.encode()?
                );
            }
        }
        transport = Some(node);
    }
    let a2a = match &args.a2a {
        Some(path) => {
            let file: A2aFile = serde_json::from_slice(&std::fs::read(path)?)
                .map_err(|error| format!("invalid A2A configuration: {error}"))?;
            for agent in &file.agents {
                // Fail at startup, not at the first request of a client.
                let reference = ruza::DefinitionRef {
                    kind: ruza::DefinitionKind::Agent,
                    id: agent.id.clone(),
                    version: agent.version.clone(),
                };
                runtime.describe_agent(&reference).await?;
            }
            Some(file.into_config(|name| std::env::var(name).ok())?)
        }
        None => None,
    };
    let config = ServerConfig {
        token,
        users,
        webhooks,
        allowed_origin: args.allowed_origin,
        assets: args.assets,
        embedder,
        providers: Some(Arc::new(tokio::sync::Mutex::new(providers))),
        #[cfg(feature = "mcp")]
        mcp: if args.mcp_workflows.is_empty() && args.mcp_agents.is_empty() {
            None
        } else {
            Some(ruza::mcp::McpServer::with_agents_and_workflows(
                (*runtime).clone(),
                &args.mcp_workflows,
                &args.mcp_agents,
                std::time::Duration::from_secs(30),
            )?)
        },
        a2a,
        #[cfg(feature = "otel")]
        otlp_endpoint: args.otlp_endpoint,
    };
    config.validate()?;
    let listener = TcpListener::bind(args.bind).await?;
    tracing::info!(target: "ruza_server", address = %listener.local_addr()?, "Ruza server started");
    let bot = {
        let runtime = runtime.clone();
        async move {
            #[cfg(feature = "feishu")]
            if let Some((name, feishu)) = feishu {
                return feishu.listen(&runtime, &name).await;
            }
            let _ = runtime;
            std::future::pending::<ruza::Result<()>>().await
        }
    };
    let serving = {
        let runtime = runtime.clone();
        async move {
            #[cfg(feature = "iroh")]
            if let Some(transport) = transport {
                return ruza_server::serve_with_iroh(listener, runtime, config, transport).await;
            }
            serve(listener, runtime, config).await
        }
    };
    tokio::select! {
        result = serving => Ok(result?),
        // It ends by itself only if the platform refuses the app: say so instead of going on mute.
        Err(error) = bot => {
            runtime.shutdown(std::time::Duration::from_secs(10)).await?;
            Err(error.into())
        }
    }
}

#[cfg(feature = "feishu")]
fn parse_feishu(
    data: &[u8],
    lookup: impl Fn(&str) -> Option<String>,
) -> Result<
    (
        ruza::channels::ChannelConfig,
        ruza::channels::feishu::Feishu,
    ),
    BoxError,
> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct File {
        app_id: String,
        app_secret_env: String,
        agent: String,
        /// `*` stands for everyone who can reach the bot.
        allowed_senders: Vec<String>,
        #[serde(default)]
        approvers: Vec<String>,
        /// The channel's name, which its conversations belong to.
        #[serde(default = "default_name")]
        name: String,
        base_url: Option<String>,
    }
    fn default_name() -> String {
        "feishu".into()
    }
    let file: File =
        serde_json::from_slice(data).map_err(|error| format!("invalid Feishu file: {error}"))?;
    let secret = lookup(&file.app_secret_env)
        .ok_or_else(|| format!("no app secret in the variable {}", file.app_secret_env))?;
    let mut config = ruza::channels::feishu::FeishuConfig::new(file.app_id, secret);
    if !file.allowed_senders.iter().any(|sender| sender == "*") {
        config = config.with_allowed_senders(file.allowed_senders);
    }
    if let Some(url) = file.base_url {
        config = config.with_base_url(url);
    }
    let target = ruza::Target::new(ruza::TargetKind::Agent, file.agent);
    let channel =
        ruza::channels::ChannelConfig::new(file.name, target).with_approvers(file.approvers);
    Ok((channel, ruza::channels::feishu::Feishu::new(config)?))
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct WebhookConfig {
    name: String,
    token_env: String,
    thread_id: ruza::ThreadId,
    target: WebhookTarget,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct WebhookTarget {
    kind: ruza::TargetKind,
    id: String,
    version: String,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct A2aFile {
    public_url: String,
    agents: Vec<ruza_server::A2aAgent>,
    #[serde(default)]
    clients: Vec<A2aClient>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct A2aClient {
    name: String,
    token_env: String,
}

impl A2aFile {
    fn into_config(
        self,
        lookup: impl Fn(&str) -> Option<String>,
    ) -> Result<ruza_server::A2aConfig, BoxError> {
        let mut config = ruza_server::A2aConfig::new(self.public_url);
        for agent in self.agents {
            config = config.with_agent(agent);
        }
        for client in self.clients {
            let token = lookup(&client.token_env)
                .ok_or_else(|| format!("no A2A token in the variable {}", client.token_env))?;
            config = config.with_client(client.name, token);
        }
        Ok(config)
    }
}

fn parse_users(
    data: &[u8],
    lookup: impl Fn(&str) -> Option<String>,
) -> Result<Vec<ruza_server::User>, BoxError> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Entry {
        name: String,
        token_env: String,
    }
    let entries: Vec<Entry> =
        serde_json::from_slice(data).map_err(|error| format!("invalid users file: {error}"))?;
    entries
        .into_iter()
        .map(|entry| {
            let token = lookup(&entry.token_env)
                .ok_or_else(|| format!("no token in the variable {}", entry.token_env))?;
            Ok(ruza_server::User::new(entry.name, token)?)
        })
        .collect()
}

fn parse_webhooks(
    data: &[u8],
    lookup: impl Fn(&str) -> Option<String>,
) -> Result<Vec<WebhookBinding>, BoxError> {
    let configs: Vec<WebhookConfig> =
        serde_json::from_slice(data).map_err(|_| "invalid webhook configuration")?;
    let mut bindings = Vec::with_capacity(configs.len());
    for config in configs {
        if config.token_env.is_empty()
            || config.token_env.contains('=')
            || config.token_env.contains('\0')
        {
            return Err("invalid webhook token environment variable name".into());
        }
        let token =
            lookup(&config.token_env).ok_or("webhook token environment variable is not set")?;
        let target = ruza::Target::new(config.target.kind, config.target.id)
            .with_version(config.target.version);
        bindings.push(
            WebhookBinding::new(config.name, token, config.thread_id, target)
                .map_err(|_| "invalid webhook binding")?,
        );
    }
    Ok(bindings)
}

fn parse_model_reference(value: &str) -> Result<ruza::ModelRef, String> {
    let (id, version) = value
        .split_once('@')
        .ok_or_else(|| "observation models must use ID@VERSION".to_string())?;
    if id.is_empty()
        || version.is_empty()
        || version.contains('@')
        || id.contains('*')
        || version.contains('*')
        || value.chars().any(char::is_whitespace)
        || value.chars().any(char::is_control)
        || version.starts_with("preview-")
    {
        return Err("observation models must name an exact registered version".into());
    }
    Ok(ruza::ModelRef {
        id: id.into(),
        version: version.into(),
    })
}

#[derive(Clone)]
pub struct BackgroundWorkflow {
    tool: String,
    workflow: ruza::DefinitionRef,
}

fn parse_background_workflow(value: &str) -> Result<BackgroundWorkflow, String> {
    let invalid = || {
        "background workflows must use TOOL=WORKFLOW@VERSION with an exact registered version"
            .to_string()
    };
    let (tool, target) = value.split_once('=').ok_or_else(invalid)?;
    let (id, version) = target.split_once('@').ok_or_else(invalid)?;
    if [tool, id, version].iter().any(|part| part.is_empty())
        || value
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '*')
        || tool.contains('@')
        || target.contains('=')
        || version.contains('@')
        || version == "current"
        || version.starts_with("preview-")
    {
        return Err(invalid());
    }
    Ok(BackgroundWorkflow {
        tool: tool.into(),
        workflow: ruza::DefinitionRef {
            kind: ruza::DefinitionKind::Workflow,
            id: id.into(),
            version: version.into(),
        },
    })
}

#[cfg(feature = "iroh")]
pub fn parse_agent_reference(value: &str) -> Result<ruza::DefinitionRef, String> {
    let (id, version) = value
        .split_once('@')
        .ok_or_else(|| "agent exports must use ID@VERSION".to_string())?;
    if id.is_empty()
        || version.is_empty()
        || version.contains('@')
        || id.contains('*')
        || version.contains('*')
        || version == "current"
        || value.chars().any(char::is_whitespace)
        || value.chars().any(char::is_control)
        || version.starts_with("preview-")
    {
        return Err("agent exports must name an exact published version".into());
    }
    Ok(ruza::DefinitionRef {
        kind: ruza::DefinitionKind::Agent,
        id: id.into(),
        version: version.into(),
    })
}

/// Offline sample agent: scripted replies that request one approval, for trying clients without
/// any model provider.
fn register_sample_agent(registry: &mut Registry, max_output_tokens: u64) -> ruza::Result<()> {
    let model = AgentModel::Scripted {
        turns: vec![
            ScriptedTurn::tool_call(
                "demo-call",
                "confirm_request",
                json!({"text": "offline sample request"}),
            ),
            ScriptedTurn::text("The offline sample finished."),
        ],
    };
    registry.register_model_source(
        ruza::config::ModelRef {
            id: "demo".into(),
            version: "1".into(),
        },
        "Offline sample",
        model.clone(),
    )?;
    registry.register_agent(
        AgentDefinition::new("demo-agent", "1", model)
            .with_instructions("Offline sample model; replies come from a fixed script.")
            .with_tools(["confirm_request"])
            .with_limits(3, 120_000, max_output_tokens),
    )
}

/// Sample tools and workflows used by `serve` and `mcp` when no application code is attached.
pub fn sample_registry() -> ruza::Result<Registry> {
    let mut registry = Registry::new();
    registry.register_tool::<String, String, _>("prepare", "1", false, |_, input| {
        Ok(input.trim().to_string())
    })?;
    registry.register_tool::<String, String, _>("confirm", "1", true, |_, input| Ok(input))?;
    registry.register_tool::<ToolRequest, ToolRequest, _>(
        "confirm_request",
        "1",
        true,
        |_, input| Ok(input),
    )?;
    registry.describe_tool(
        "confirm_request",
        "1",
        "Ask the user to approve and confirm a text before acting",
    )?;
    registry.register_workflow(Workflow::new(
        "demo",
        "1",
        WorkflowNode::Sequence {
            id: "root".into(),
            steps: vec![
                WorkflowNode::tool("prepare", "prepare"),
                WorkflowNode::tool("confirm", "confirm"),
            ],
        },
    ))?;
    registry.register_tool::<ToolRequest, ToolRequest, _>("mcp_echo", "1", false, |_, input| {
        Ok(input)
    })?;
    registry.register_workflow(Workflow::new(
        "mcp-echo",
        "1",
        WorkflowNode::Sequence {
            id: "root".into(),
            steps: vec![WorkflowNode::tool("echo", "mcp_echo")],
        },
    ))?;
    registry.register_workflow(Workflow::new(
        "wait-demo",
        "1",
        WorkflowNode::wait_input::<String>("input", "Enter some text"),
    ))?;
    Ok(registry)
}

#[cfg(test)]
mod config_tests {
    use super::*;

    fn parse(input: &str) -> Result<Vec<WebhookBinding>, BoxError> {
        parse_webhooks(input.as_bytes(), |name| match name {
            "BOT_TOKEN" => Some("secret".into()),
            _ => None,
        })
    }

    #[cfg(feature = "feishu")]
    #[test]
    fn a_feishu_file_names_the_agent_and_who_may_use_it() {
        let parse = |text: &str| {
            parse_feishu(text.as_bytes(), |name| {
                (name == "SECRET").then(|| "s3cret".to_owned())
            })
        };
        let (channel, feishu) = parse(
            r#"{"app_id":"cli_1","app_secret_env":"SECRET","agent":"ruza","allowed_senders":["ou_1"],"approvers":["ou_1"]}"#,
        )
        .unwrap();
        assert_eq!((&*channel.name, &*channel.target.id), ("feishu", "ruza"));
        assert_eq!(channel.approvers, ["ou_1"]);
        let shown = format!("{feishu:?}");
        assert!(
            shown.contains("Some([\"ou_1\"])") && !shown.contains("s3cret"),
            "{shown}"
        );
        let (_, open) = parse(
            r#"{"app_id":"cli_1","app_secret_env":"SECRET","agent":"ruza","allowed_senders":["*"]}"#,
        )
        .unwrap();
        assert!(format!("{open:?}").contains("allowed_senders: None"));
        for wrong in [
            // Who may write to the agent has to be said.
            r#"{"app_id":"cli_1","app_secret_env":"SECRET","agent":"ruza"}"#,
            r#"{"app_id":"cli_1","app_secret_env":"OTHER","agent":"ruza","allowed_senders":[]}"#,
            r#"{"app_id":"cli_1","app_secret":"s3cret","agent":"ruza","allowed_senders":[]}"#,
        ] {
            assert!(parse(wrong).is_err(), "{wrong}");
        }
    }

    #[test]
    fn users_come_from_a_file_and_their_tokens_from_the_environment() {
        let parse = |text: &str| {
            parse_users(text.as_bytes(), |name| {
                (name == "ANN").then(|| "secret".to_owned())
            })
        };
        let users = parse(r#"[{"name":"ann","token_env":"ANN"}]"#).unwrap();
        assert_eq!(users[0].resource_id(), "user:ann");
        let missing = parse(r#"[{"name":"bob","token_env":"BOB"}]"#)
            .err()
            .unwrap();
        assert!(missing.to_string().contains("BOB"));
        // A token written into the file is a mistake worth stopping for.
        assert!(parse(r#"[{"name":"ann","token":"secret"}]"#).is_err());
    }

    #[test]
    fn accepts_exact_agent_and_workflow_targets() {
        for kind in ["agent", "workflow"] {
            let input = format!(
                r#"[{{"name":"bot","token_env":"BOT_TOKEN","thread_id":"thread","target":{{"kind":"{kind}","id":"demo","version":"1"}}}}]"#
            );
            assert_eq!(parse(&input).unwrap().len(), 1);
        }
    }

    #[test]
    fn a2a_clients_take_their_tokens_from_the_environment() {
        let parse = |input: &str| -> Result<ruza_server::A2aConfig, BoxError> {
            serde_json::from_str::<A2aFile>(input)?
                .into_config(|name| (name == "PARTNER").then(|| "secret".into()))
        };
        let file = |client: &str| {
            format!(
                r#"{{"public_url":"https://example.com","agents":[{{"id":"a","version":"1","description":"An agent.","budget":{{"max_total_tokens":10}}}}],"clients":[{client}]}}"#
            )
        };
        let config = ServerConfig {
            token: Some("host".into()),
            a2a: Some(parse(&file(r#"{"name":"p","token_env":"PARTNER"}"#)).unwrap()),
            ..ServerConfig::default()
        };
        config.validate().unwrap();
        assert!(parse(&file(r#"{"name":"p","token_env":"MISSING"}"#)).is_err());
        // A token written into the file itself is refused.
        assert!(parse(&file(r#"{"name":"p","token":"secret"}"#)).is_err());
    }

    #[test]
    fn rejects_invalid_configuration_without_exposing_secrets() {
        for input in [
            r#"[{"name":"bot","token_env":"BOT_TOKEN","thread_id":"thread","target":{"kind":"agent","id":"demo","version":"1","extra":"secret"}}]"#,
            r#"[{"name":"bot","token_env":"BOT_TOKEN","thread_id":"thread","target":{"kind":"agent","id":"demo"}}]"#,
            r#"[{"name":"bot","token_env":"MISSING","thread_id":"thread","target":{"kind":"agent","id":"demo","version":"1"}}]"#,
            r#"[{"name":"bot","token_env":"BOT_TOKEN","thread_id":"thread","target":{"kind":"invalid","id":"demo","version":"1"}}]"#,
        ] {
            let error = match parse(input) {
                Ok(_) => panic!("invalid configuration accepted"),
                Err(error) => error,
            };
            assert!(!error.to_string().contains("secret"));
        }
    }
}
