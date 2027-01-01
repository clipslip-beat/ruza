//! The `ruza` command.
//!
//! Without a subcommand it opens the terminal coding agent on the current directory. The agent,
//! its tools and the session store run inside this process behind a private `/v1` server; pass
//! `--server` to drive an agent on a running Ruza server instead.

#[cfg(feature = "iroh")]
mod background_agents;
mod config;
mod dev;
mod exec;
mod local;
mod mcp;
mod models;
mod plugins;
#[cfg(feature = "iroh")]
mod remote;
mod scaffold;
mod serve;

use clap::{Args, Parser, Subcommand};
use ruza_client::{ApiClient, ConnectionConfig, ErrorBody, Resolution, Run, ThreadPatch};
use ruza_tools::{ApprovalPolicy, Workspace};
use ruza_tui::app::StartMode;
use serde::Serialize;
use std::{
    collections::BTreeMap,
    io::Read,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};
use tracing_subscriber::{filter::filter_fn, prelude::*};

#[derive(Parser)]
#[command(
    name = "ruza",
    version,
    about = "Terminal coding agent and server for the Ruza agent runtime",
    long_about = "Terminal coding agent and server for the Ruza agent runtime.\n\n\
        Sessions are stored per project and survive crashes: a pending approval is still there \
        after a restart, and an approved command never runs twice.\n\n\
        Configure a model with --model, RUZA_MODEL or ~/.ruza/config.toml, and export the \
        provider's API key (or use ollama/... or --offline without an API key)."
)]
struct Cli {
    #[command(flatten)]
    session: SessionArgs,
    /// Prompt to send as soon as the session opens.
    prompt: Option<String>,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Args, Clone, Default)]
struct SessionArgs {
    /// Model as provider/model, e.g. openai/gpt-5, openai-compatible/gpt-4o, anthropic/claude-sonnet-4-5, ollama/qwen3, or `auto`.
    #[arg(long, short = 'm', env = "RUZA_MODEL")]
    model: Option<String>,
    /// Custom base URL for the model provider endpoint.
    #[arg(long, env = "RUZA_BASE_URL")]
    base_url: Option<String>,
    /// API key override for the configured model provider. Prefer provider environment variables or RUZA_API_KEY.
    #[arg(long, env = "RUZA_API_KEY", hide_env_values = true)]
    api_key: Option<String>,
    /// Automatically query the provider endpoint for available models and register them for `/model`.
    #[arg(long)]
    discover_models: bool,
    /// When to ask before acting: on-request / ask (edits and commands), auto-edit (commands only)
    /// or full-auto / never (use only in a disposable sandbox).
    #[arg(
        long,
        short = 'a',
        value_parser = ["on-request", "auto-edit", "full-auto", "ask", "never"]
    )]
    approval: Option<String>,
    /// Apply file edits automatically and ask before running shell commands.
    #[arg(long, conflicts_with_all = ["approval", "full_auto"])]
    auto_edit: bool,
    /// Run edits and commands without asking (use only in a disposable sandbox).
    #[arg(long, conflicts_with_all = ["approval", "auto_edit"])]
    full_auto: bool,
    /// Use a built-in offline scripted model without any API key or network provider.
    #[arg(long)]
    offline: bool,
    /// Enable JavaScript orchestration of declared tools with approval-gated writes.
    #[arg(long)]
    code_mode: bool,
    /// Run Code Mode with an explicitly selected WebAssembly component.
    #[arg(long, value_name = "COMPONENT")]
    code_mode_wasm: Option<PathBuf>,
    /// Additional directory of WebAssembly plugin manifests (`*.toml`) to load.
    #[arg(long, value_name = "DIR")]
    wasm_plugin_dir: Option<PathBuf>,
    /// Disable built-in read-only specialist subagents (`explorer` and `reviewer`).
    #[arg(long)]
    no_subagents: bool,
    /// Maximum concurrent specialist subagents (`1..=32`, default `8`).
    #[arg(long)]
    max_subagents: Option<usize>,
    /// Project directory the agent may read and change. Defaults to the current directory.
    #[arg(long = "cd", short = 'C')]
    workspace: Option<PathBuf>,
    /// Use an agent on a running Ruza server instead of the local one.
    #[arg(long, env = "RUZA_SERVER")]
    server: Option<String>,
    /// Bearer token for --server. Prefer the environment variable.
    #[arg(long, env = "RUZA_TOKEN", hide_env_values = true)]
    token: Option<String>,
    /// Agent to use when the server offers several.
    #[arg(long)]
    agent: Option<String>,
    /// Command sandbox: workspace-write (default; writes only inside the project) or off.
    #[arg(long, value_parser = ["workspace-write", "off"])]
    sandbox: Option<String>,
    /// Let sandboxed commands use the network.
    #[arg(long)]
    network: bool,
    /// The JSON Schema of replies, once read from its file.
    #[arg(skip)]
    output_schema: Option<serde_json::Value>,
    /// The program ends after one answer, so a title would be asked for and then thrown away.
    #[arg(skip)]
    one_shot: bool,
}

impl SessionArgs {
    fn merge(&self, child: &Self) -> Self {
        Self {
            model: merge_env_opt(&self.model, &child.model, "RUZA_MODEL"),
            base_url: merge_env_opt(&self.base_url, &child.base_url, "RUZA_BASE_URL"),
            api_key: merge_env_opt(&self.api_key, &child.api_key, "RUZA_API_KEY"),
            discover_models: self.discover_models || child.discover_models,
            approval: child.approval.clone().or_else(|| self.approval.clone()),
            auto_edit: self.auto_edit || child.auto_edit,
            full_auto: self.full_auto || child.full_auto,
            offline: self.offline || child.offline,
            code_mode: self.code_mode || child.code_mode,
            code_mode_wasm: child
                .code_mode_wasm
                .clone()
                .or_else(|| self.code_mode_wasm.clone()),
            wasm_plugin_dir: child
                .wasm_plugin_dir
                .clone()
                .or_else(|| self.wasm_plugin_dir.clone()),
            no_subagents: self.no_subagents || child.no_subagents,
            max_subagents: child.max_subagents.or(self.max_subagents),
            workspace: child.workspace.clone().or_else(|| self.workspace.clone()),
            server: merge_env_opt(&self.server, &child.server, "RUZA_SERVER"),
            token: merge_env_opt(&self.token, &child.token, "RUZA_TOKEN"),
            agent: child.agent.clone().or_else(|| self.agent.clone()),
            sandbox: child.sandbox.clone().or_else(|| self.sandbox.clone()),
            network: self.network || child.network,
            output_schema: None,
            one_shot: false,
        }
    }
}

fn merge_env_opt(
    parent: &Option<String>,
    child: &Option<String>,
    env_name: &str,
) -> Option<String> {
    let env_val = std::env::var(env_name).ok().filter(|v| !v.is_empty());
    match (parent, child) {
        (_, Some(c)) if Some(c) != env_val.as_ref() => Some(c.clone()),
        (Some(p), _) if Some(p) != env_val.as_ref() => Some(p.clone()),
        (_, Some(c)) => Some(c.clone()),
        (Some(p), None) => Some(p.clone()),
        (None, None) => None,
    }
}

#[derive(Subcommand)]
enum Command {
    /// Run one prompt non-interactively and print the reply.
    Exec {
        #[command(flatten)]
        session: SessionArgs,
        /// Print every run event as a JSON line instead of the reply text.
        #[arg(long)]
        json: bool,
        /// Continue this session instead of starting a new one.
        #[arg(long = "session")]
        session_id: Option<String>,
        /// Reply with JSON that fits the JSON Schema in this file, and print nothing else on
        /// standard output. Its root has to describe an object.
        #[arg(long, value_name = "FILE")]
        output_schema: Option<PathBuf>,
        /// Attach a picture (PNG, JPEG, GIF or WebP) for models that read them; repeatable.
        #[arg(long = "image", short = 'i', value_name = "FILE")]
        images: Vec<PathBuf>,
        /// Leave that session as it is, and continue a copy of it.
        #[arg(long, requires = "session_id")]
        fork: bool,
        /// Cancel the run and fail if it does not complete within this many seconds.
        #[arg(long = "timeout", value_name = "SECS")]
        timeout_secs: Option<u64>,
        /// Start no further model call once the run has cost this many US dollars, by list
        /// price. The call that crosses the limit still completes. A model without a known
        /// price stops after its first call.
        #[arg(long, value_name = "USD", value_parser = parse_max_cost)]
        max_cost: Option<u64>,
        /// The prompt; read from stdin when omitted or `-`.
        prompt: Vec<String>,
    },
    /// Resume a session in the interactive interface (the latest one by default).
    Resume {
        #[command(flatten)]
        session: SessionArgs,
        /// Session ID, as printed by `ruza sessions`.
        id: Option<String>,
    },
    /// List, rename or archive sessions of this project.
    Sessions {
        #[command(flatten)]
        session: SessionArgs,
        /// List archived sessions instead of active ones.
        #[arg(long)]
        archived: bool,
        /// Print output as JSON.
        #[arg(long)]
        json: bool,
        #[command(subcommand)]
        action: Option<Box<SessionsCommand>>,
    },
    /// Reconcile an interrupted tool call whose outcome is unknown.
    Resolve(ResolveArgs),
    /// Check configuration, workspace, OS sandbox, provider credentials and MCP setup.
    Doctor {
        #[command(flatten)]
        session: SessionArgs,
        /// Print the diagnostic report as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Discover available models from a custom base URL or provider endpoint.
    Models(ModelsArgs),
    /// Serve the /v1 HTTP and WebSocket API.
    Serve(Box<serve::ServeArgs>),
    /// Serve workflows and non-interactive agents to an MCP client over stdio.
    Mcp(serve::McpArgs),
    /// Create a new application project that uses the Ruza SDK.
    New {
        /// Directory to create; it must not exist yet.
        path: PathBuf,
        /// Use the crates in a local checkout of the Ruza repository instead of crates.io.
        #[arg(long)]
        sdk_path: Option<PathBuf>,
    },
    /// Rebuild and restart an application project when its sources change.
    Dev {
        /// Application project to watch (its `src/` and `Cargo.toml`).
        #[arg(long, default_value = ".")]
        project: PathBuf,
    },
    /// Forward a local port to a remote Ruza server over iroh.
    #[cfg(feature = "iroh")]
    Remote {
        /// Endpoint ID (public key) of the remote `ruza serve --iroh`; or pass `--ticket`.
        #[arg(long, conflicts_with = "ticket")]
        endpoint: Option<iroh::EndpointId>,
        /// Self-contained `ruza-ticket-v1:...` pairing ticket printed by `ruza serve --iroh --print-ticket`.
        #[arg(long, conflicts_with = "endpoint")]
        ticket: Option<String>,
        /// This client's identity key, created on first use; the server must list its ID in `--iroh-allow`.
        #[arg(long)]
        key: PathBuf,
        /// Loopback address to listen on, for example `127.0.0.1:4111`; point clients at it.
        #[arg(long)]
        bind: std::net::SocketAddr,
        /// Custom iroh relay server, when the remote uses one.
        #[arg(long)]
        relay_url: Option<iroh::RelayUrl>,
    },
    /// Push or pull content-addressed workspace file bundles over iroh (`ruza/v1/sync`).
    #[cfg(feature = "iroh")]
    Sync {
        #[command(subcommand)]
        action: SyncCommand,
    },
    /// Print the iroh endpoint ID of a key file.
    #[cfg(feature = "iroh")]
    IrohId {
        /// Identity key file; it is created when missing.
        #[arg(long)]
        key: PathBuf,
    },
    /// Describe a remote agent and print a pinned background binding as JSON.
    #[cfg(feature = "iroh")]
    AgentBinding(background_agents::DescribeArgs),
}

#[cfg(feature = "iroh")]
#[derive(Subcommand)]
enum SyncCommand {
    /// Push local workspace files to an authorized remote peer.
    Push {
        /// Endpoint ID of the peer serving `--iroh-sync-dir`; or pass `--ticket`.
        #[arg(long, conflicts_with = "ticket")]
        endpoint: Option<iroh::EndpointId>,
        /// Pairing ticket printed by `ruza serve --iroh --print-ticket`.
        #[arg(long, conflicts_with = "endpoint")]
        ticket: Option<String>,
        /// This client's identity key, created on first use; the peer must list it in `--iroh-sync-allow`.
        #[arg(long)]
        key: PathBuf,
        /// Custom iroh relay server, when the peer uses one.
        #[arg(long)]
        relay_url: Option<iroh::RelayUrl>,
        /// Local directory the paths are relative to.
        #[arg(long = "cd", short = 'C', default_value = ".")]
        workspace: PathBuf,
        /// Files to send, relative to `--cd`; the peer must allow writes (`--iroh-sync-write`).
        #[arg(required = true)]
        paths: Vec<String>,
    },
    /// Pull files from an authorized remote peer into a local directory.
    Pull {
        /// Endpoint ID of the peer serving `--iroh-sync-dir`; or pass `--ticket`.
        #[arg(long, conflicts_with = "ticket")]
        endpoint: Option<iroh::EndpointId>,
        /// Pairing ticket printed by `ruza serve --iroh --print-ticket`.
        #[arg(long, conflicts_with = "endpoint")]
        ticket: Option<String>,
        /// This client's identity key, created on first use; the peer must list it in `--iroh-sync-allow`.
        #[arg(long)]
        key: PathBuf,
        /// Custom iroh relay server, when the peer uses one.
        #[arg(long)]
        relay_url: Option<iroh::RelayUrl>,
        /// Local directory that receives the files.
        #[arg(long = "out", short = 'o', default_value = ".")]
        out_dir: PathBuf,
        /// Files to fetch, relative to the peer's `--iroh-sync-dir`; every file is SHA-256 verified.
        #[arg(required = true)]
        paths: Vec<String>,
    },
}

#[derive(Args)]
struct ModelsArgs {
    #[command(flatten)]
    session: SessionArgs,
    /// Provider dialect (`openai-compatible`, `openai`, `anthropic`, `gemini`, `ollama`, `deepseek`, `openrouter`, `groq`, `mistral`, `xai`).
    #[arg(long, short = 'p')]
    provider: Option<String>,
    /// Case-insensitive substring filter applied to discovered model IDs.
    #[arg(long, short = 'f')]
    filter: Option<String>,
    /// Print discovered models as JSON.
    #[arg(long)]
    json: bool,
}

#[derive(Args)]
struct ResolveArgs {
    #[command(flatten)]
    session: SessionArgs,
    /// Run ID (`run_...`) or session ID (`thr_...`); inspects all project sessions when omitted.
    id: Option<String>,
    /// Tool call ID as this command lists it (`nod_...:1:0`, or `cal_...` in a workflow); optional
    /// when the run has a single unknown call.
    call_id: Option<String>,
    /// Mark the interrupted call as failed.
    #[arg(long, conflicts_with = "output")]
    failed: bool,
    /// Mark the interrupted call as completed with this JSON output value.
    #[arg(long, value_name = "JSON", conflicts_with = "failed")]
    output: Option<String>,
    /// Error message recorded when `--failed` is set.
    #[arg(long, requires = "failed")]
    message: Option<String>,
    /// Record the result and end the run instead of continuing it. Needs no model, and works after
    /// the agent's options or project instructions changed.
    #[arg(long)]
    end: bool,
    /// Print the inspection list or updated run as JSON.
    #[arg(long)]
    json: bool,
}

#[derive(Subcommand)]
enum SessionsCommand {
    /// Rename a session.
    Rename {
        #[command(flatten)]
        session: SessionArgs,
        /// Session ID, as printed by `ruza sessions`.
        id: String,
        /// New session title.
        #[arg(required = true)]
        title: Vec<String>,
    },
    /// Archive a session (or restore it with `--unarchive`).
    Archive {
        #[command(flatten)]
        session: SessionArgs,
        /// Session ID, as printed by `ruza sessions`.
        id: String,
        /// Restore an archived session back to the active list.
        #[arg(long)]
        unarchive: bool,
    },
    /// Copy a session, to go on in another way and keep the original.
    Fork {
        #[command(flatten)]
        session: SessionArgs,
        /// Session ID, as printed by `ruza sessions`.
        id: String,
    },
    /// Write a session to standard output, to go on with it on another machine.
    Export {
        #[command(flatten)]
        session: SessionArgs,
        /// Session ID, as printed by `ruza sessions`.
        id: String,
    },
    /// Take over a session that `ruza sessions export` wrote, or what is new in it.
    Import {
        #[command(flatten)]
        session: SessionArgs,
        /// The file, or `-` for standard input.
        file: PathBuf,
    },
    /// Delete a session for good, with its messages, runs and undo copies. Cancels what still runs.
    Delete {
        #[command(flatten)]
        session: SessionArgs,
        /// Session ID, as printed by `ruza sessions`.
        id: String,
        /// Do not ask for confirmation.
        #[arg(long, short)]
        yes: bool,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let base_session = cli.session;
    let result = match cli.command {
        None => interactive(base_session, StartMode::New, cli.prompt).await,
        Some(Command::Resume { session, id }) => {
            let start = id.map_or(StartMode::Latest, StartMode::Thread);
            interactive(base_session.merge(&session), start, None).await
        }
        Some(Command::Exec {
            session,
            json,
            session_id,
            output_schema,
            images,
            fork,
            timeout_secs,
            max_cost,
            prompt,
        }) => {
            if timeout_secs == Some(0) {
                return fail("--timeout must be greater than zero");
            }
            let mut merged = base_session.merge(&session);
            merged.one_shot = true;
            if let Some(path) = &output_schema {
                match read_output_schema(path) {
                    Ok(schema) => merged.output_schema = Some(schema),
                    Err(error) => return fail(&error),
                }
            }
            let images: Result<Vec<_>, _> = images
                .iter()
                .map(|path| ruza_tui::image::image_part(path))
                .collect();
            let input = images.and_then(|images| {
                let (text, stdin_consumed) = exec_prompt(prompt)?;
                let commands = prompt_commands(&merged);
                let text = ruza_tui::commands::expand(&commands, &text).unwrap_or(text);
                Ok((ruza_tui::image::prompt(text, images), stdin_consumed))
            });
            return match input {
                Ok((prompt, stdin_consumed)) => match connect(&merged).await {
                    Ok(connection) => {
                        let mut thread_id = session_id;
                        if let Some(id) = thread_id.as_mut().filter(|_| fork) {
                            match connection.client.fork_thread(id, None).await {
                                Ok(copy) => *id = copy.id,
                                Err(error) => {
                                    connection.close().await;
                                    return fail(&format!("cannot fork session {id}: {error}"));
                                }
                            }
                        }
                        let options = exec::ExecOptions {
                            prompt,
                            agent: merged.agent.clone(),
                            json,
                            structured: output_schema.is_some(),
                            thread_id,
                            context_window: connection.context_window.clone(),
                            notices: connection.notices.clone(),
                            timeout: timeout_secs.map(Duration::from_secs),
                            max_cost_micro_usd: max_cost,
                            stdin_consumed,
                        };
                        let code = exec::run(connection.client.clone(), options).await;
                        connection.close().await;
                        code
                    }
                    Err(error) => fail(&error),
                },
                Err(error) => fail(&error),
            };
        }
        Some(Command::Sessions {
            session,
            archived,
            json,
            action,
        }) => {
            let merged = base_session.merge(&session);
            handle_sessions(merged, archived, json, action.map(|a| *a)).await
        }
        Some(Command::Resolve(mut args)) => {
            args.session = base_session.merge(&args.session);
            resolve_unknown(args).await
        }
        Some(Command::Doctor { session, json }) => doctor(base_session.merge(&session), json),
        Some(Command::Models(mut args)) => {
            args.session = base_session.merge(&args.session);
            list_models(args).await
        }
        Some(Command::Serve(args)) => {
            init_logging();
            serve::run(*args).await.map_err(|error| error.to_string())
        }
        Some(Command::Mcp(args)) => serve::mcp(args).await.map_err(|error| error.to_string()),
        Some(Command::New { path, sdk_path }) => scaffold::create(&path, sdk_path.as_deref())
            .await
            .map(|()| {
                println!(
                    "Created {0}. Run it with: ruza dev --project {0:?}",
                    path.display()
                )
            })
            .map_err(|error| error.to_string()),
        Some(Command::Dev { project }) => {
            dev::run(&project).await.map_err(|error| error.to_string())
        }
        #[cfg(feature = "iroh")]
        Some(Command::Remote {
            endpoint,
            ticket,
            key,
            bind,
            relay_url,
        }) => remote::run(endpoint, ticket, &key, bind, relay_url)
            .await
            .map_err(|error| error.to_string()),
        #[cfg(feature = "iroh")]
        Some(Command::Sync { action }) => match action {
            SyncCommand::Push {
                endpoint,
                ticket,
                key,
                relay_url,
                workspace,
                paths,
            } => remote::sync_push(endpoint, ticket, &key, relay_url, &workspace, paths)
                .await
                .map_err(|error| error.to_string()),
            SyncCommand::Pull {
                endpoint,
                ticket,
                key,
                relay_url,
                out_dir,
                paths,
            } => remote::sync_pull(endpoint, ticket, &key, relay_url, &out_dir, paths)
                .await
                .map_err(|error| error.to_string()),
        },
        #[cfg(feature = "iroh")]
        Some(Command::IrohId { key }) => remote::identity(&key)
            .map(|id| println!("{id}"))
            .map_err(|error| error.to_string()),
        #[cfg(feature = "iroh")]
        Some(Command::AgentBinding(args)) => background_agents::describe(args)
            .await
            .map_err(|error| error.to_string()),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => fail(&error),
    }
}

fn fail(error: &str) -> ExitCode {
    eprintln!("error: {error}");
    ExitCode::FAILURE
}

fn init_logging() {
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(std::io::stderr)
                .with_filter(filter_fn(|metadata| {
                    matches!(metadata.target(), "ruza_server" | "ruza::feishu")
                        && *metadata.level() <= tracing::Level::INFO
                })),
        )
        .init();
}

/// Reads dollars, such as `0.50` or `$0.50`, as millionths of a dollar.
fn parse_max_cost(text: &str) -> Result<u64, String> {
    let dollars: f64 = text
        .trim()
        .trim_start_matches('$')
        .parse()
        .map_err(|_| "expected an amount in US dollars, such as 0.50".to_owned())?;
    let micros = (dollars * 1_000_000.0).round();
    // The upper bound only keeps the conversion exact.
    if !(1.0..=1e15).contains(&micros) {
        return Err("must be at least 0.000001 and at most 1000000000 US dollars".into());
    }
    Ok(micros as u64)
}

/// Returns `(prompt_text, stdin_was_consumed)`.
fn read_output_schema(path: &Path) -> Result<serde_json::Value, String> {
    let shown = path.display();
    let text =
        std::fs::read_to_string(path).map_err(|error| format!("cannot read {shown}: {error}"))?;
    let schema: serde_json::Value =
        serde_json::from_str(&text).map_err(|error| format!("{shown} is not JSON: {error}"))?;
    if schema["type"] != "object" {
        return Err(format!(
            "the schema in {shown} has to describe an object: {{\"type\": \"object\", …}}"
        ));
    }
    Ok(schema)
}

/// Prompts that are slash commands: of the project first, and then of the user.
fn prompt_commands(args: &SessionArgs) -> Vec<ruza_tui::commands::PromptCommand> {
    let project = args.workspace.clone().unwrap_or_else(|| ".".into());
    let mut roots = vec![project.join(".ruza").join("commands")];
    roots.extend(config::home().ok().map(|home| home.join("commands")));
    ruza_tui::commands::discover(&roots)
}

fn exec_prompt(words: Vec<String>) -> Result<(String, bool), String> {
    let joined = words.join(" ");
    if !joined.trim().is_empty() && joined != "-" {
        return Ok((joined, false));
    }
    let mut text = String::new();
    std::io::stdin()
        .read_to_string(&mut text)
        .map_err(|error| format!("cannot read the prompt from stdin: {error}"))?;
    if text.trim().is_empty() {
        return Err("no prompt given; pass it as an argument or on stdin".into());
    }
    Ok((text, true))
}

/// A client plus, in local mode, the in-process server it talks to.
struct Connection {
    client: ApiClient,
    local: Option<local::LocalServer>,
    local_execution: bool,
    label: String,
    workspace: Option<String>,
    /// Settings for the interactive interface that depend on where the agent runs.
    context_window: Option<ruza_client::ContextWindow>,
    compact_at_chars: Option<usize>,
    undo: Option<ruza_tui::worker::UndoHook>,
    notices: Vec<String>,
}

impl Connection {
    async fn close(self) {
        if let Some(server) = self.local {
            server.shutdown().await;
        }
    }
}

const DEFAULT_CONTEXT_CHARS: usize = 400_000;

fn connect_remote(server: &str, token: Option<&str>) -> Result<Connection, String> {
    let client = ApiClient::new(ConnectionConfig {
        base_url: server.to_owned(),
        token: token.unwrap_or_default().to_owned(),
    })
    .map_err(|error| format!("invalid --server: {error}"))?;
    Ok(Connection {
        client,
        local: None,
        local_execution: false,
        label: server.to_owned(),
        workspace: None,
        context_window: None,
        compact_at_chars: None,
        undo: None,
        notices: Vec::new(),
    })
}

fn resolve_approval(
    args: &SessionArgs,
    config_approval: Option<&str>,
) -> Result<ApprovalPolicy, String> {
    let explicit_flags = usize::from(args.auto_edit)
        + usize::from(args.full_auto)
        + usize::from(args.approval.is_some());
    if explicit_flags > 1 {
        return Err("pass only one of --approval, --auto-edit or --full-auto".into());
    }
    let approval_text = if args.full_auto {
        "full-auto".to_owned()
    } else if args.auto_edit {
        "auto-edit".to_owned()
    } else {
        args.approval
            .clone()
            .or_else(|| config_approval.map(str::to_owned))
            .unwrap_or_else(|| "on-request".into())
    };
    ApprovalPolicy::parse(&approval_text).ok_or_else(|| {
        format!("unknown approval policy {approval_text}; use on-request, auto-edit or full-auto")
    })
}

fn resolve_sandbox(
    args: &SessionArgs,
    config: &config::Config,
) -> Result<ruza_tools::Sandbox, String> {
    let network = args.network || config.network.unwrap_or(false);
    match args.sandbox.clone().or(config.sandbox.clone()).as_deref() {
        None | Some("workspace-write") => Ok(ruza_tools::Sandbox::workspace_write(network)),
        Some("off") => Ok(ruza_tools::Sandbox::Off),
        Some(other) => Err(format!(
            "unknown sandbox {other}; use workspace-write or off"
        )),
    }
}

fn resolve_workspace(args: &SessionArgs) -> Result<Workspace, String> {
    let root = match &args.workspace {
        Some(path) => path.clone(),
        None => std::env::current_dir()
            .map_err(|error| format!("cannot read the current directory: {error}"))?,
    };
    Workspace::new(&root)
        .map_err(|error| format!("cannot use {} as the project: {error}", root.display()))
}

async fn connect(args: &SessionArgs) -> Result<Connection, String> {
    connect_with_options(args, true).await
}

async fn connect_with_options(args: &SessionArgs, enable_mcp: bool) -> Result<Connection, String> {
    local::validate_code_mode_selection(args.code_mode, args.code_mode_wasm.as_deref())?;
    if (args.code_mode || args.code_mode_wasm.is_some()) && args.server.is_some() {
        return Err(
            "--code-mode configures a local agent; enable it on the remote server instead".into(),
        );
    }
    if args.output_schema.is_some() && args.server.is_some() {
        return Err(
            "--output-schema shapes the replies of a local agent; define it on the server instead"
                .into(),
        );
    }
    if let Some(server) = &args.server {
        return connect_remote(server, args.token.as_deref());
    }
    let home = config::home()?;
    let config = config::load(&home)?;
    let mut effective_base_url = args.base_url.clone().or(config.base_url.clone());
    let effective_api_key = args.api_key.clone();
    let configured_model = args.model.clone().or(config.model.clone());
    let mut extra_models = config.models.clone();
    let mut discovery_notices = Vec::new();
    let model = if args.offline {
        local::OFFLINE_MODEL_ID.to_owned()
    } else if configured_model
        .as_deref()
        .is_none_or(models::is_auto_model_spec)
        && models::has_auto_discovery_hint(
            configured_model.as_deref(),
            effective_base_url.as_deref(),
        )
    {
        let inferred_provider = configured_model
            .as_deref()
            .and_then(models::provider_from_model_spec)
            .map(str::to_owned);
        let discovered = models::discover(&models::DiscoveryRequest {
            provider: inferred_provider,
            base_url: effective_base_url.clone(),
            api_key: effective_api_key.clone(),
        })
        .await
        .map_err(|error| {
            format!(
                "automatic model discovery failed: {error}\n\
                 Pass --model <provider>/<model> explicitly or inspect with `ruza models`."
            )
        })?;
        effective_base_url = Some(discovered.base_url.clone());
        let Some(first) = discovered.models.first() else {
            return Err(format!(
                "endpoint {} returned 0 models; pass --model <provider>/<model> explicitly",
                discovered.endpoint
            ));
        };
        let primary = first.qualified.clone();
        let total = discovered.models.len();
        let cap = models::MAX_AUTO_REGISTERED_MODELS;
        for item in discovered.models.iter().skip(1).take(cap.saturating_sub(1)) {
            if !extra_models.contains(&item.qualified) {
                extra_models.push(item.qualified.clone());
            }
        }
        if total > cap {
            discovery_notices.push(format!(
                "Discovered {total} models from {} (registered first {cap}); using {primary}. Type /model to switch.",
                discovered.base_url
            ));
        } else {
            discovery_notices.push(format!(
                "Discovered {total} model{} from {}; using {primary}.{}",
                if total == 1 { "" } else { "s" },
                discovered.base_url,
                if total > 1 {
                    " Type /model to switch."
                } else {
                    ""
                }
            ));
        }
        primary
    } else {
        let explicit = configured_model.ok_or_else(|| {
            format!(
                "no model configured.\n\
                 Pass --model, set RUZA_MODEL, pass --base-url for automatic discovery, or add `model = \"openai/gpt-5\"` to {}, and export the \
                 provider's API key (or use ollama/... or --offline without an API key).\n\
                 To use an agent on a running server, pass --server.",
                home.join("config.toml").display()
            )
        })?;
        if args.discover_models || config.discover_models == Some(true) {
            let inferred_provider = models::provider_from_model_spec(&explicit).map(str::to_owned);
            match models::discover(&models::DiscoveryRequest {
                provider: inferred_provider,
                base_url: effective_base_url.clone(),
                api_key: effective_api_key.clone(),
            })
            .await
            {
                Ok(discovered) => {
                    effective_base_url = Some(discovered.base_url.clone());
                    let cap = models::MAX_AUTO_REGISTERED_MODELS;
                    let mut added = 0usize;
                    for item in &discovered.models {
                        if item.qualified == explicit || extra_models.contains(&item.qualified) {
                            continue;
                        }
                        if added >= cap.saturating_sub(1) {
                            break;
                        }
                        extra_models.push(item.qualified.clone());
                        added += 1;
                    }
                    if added > 0 {
                        discovery_notices.push(format!(
                            "Discovered {added} additional model{} from {}; type /model to switch.",
                            if added == 1 { "" } else { "s" },
                            discovered.base_url
                        ));
                    }
                }
                Err(error) => {
                    discovery_notices.push(format!("Model discovery skipped: {error}"));
                }
            }
        }
        explicit
    };
    let approval = resolve_approval(args, config.approval.as_deref())?;
    let sandbox = resolve_sandbox(args, &config)?;
    let workspace = resolve_workspace(args)?;
    let database = config::project_database(&home, workspace.root());
    let store = database.parent().map(|dir| dir.join("checkpoints"));
    let checkpoints = match &store {
        Some(dir) => Some(
            ruza_tools::Checkpoints::new(dir)
                .map_err(|error| format!("cannot create {}: {error}", dir.display()))?,
        ),
        None => None,
    };
    let subagents = !args.no_subagents && config.subagents.unwrap_or(true);
    let max_subagents = args
        .max_subagents
        .or(config.max_subagents)
        .unwrap_or(local::DEFAULT_MAX_SUBAGENTS)
        .clamp(1, local::MAX_SUBAGENTS_LIMIT);
    let settings = local::AgentSettings {
        model: model.clone(),
        base_url: effective_base_url,
        api_key: effective_api_key,
        temperature: config.temperature,
        approval,
        sandbox: sandbox.clone(),
        web: config.web.unwrap_or(true),
        pass_env: config.pass_env.clone(),
        subagents,
        max_subagents,
        max_steps: config.max_steps.unwrap_or(local::DEFAULT_MAX_STEPS),
        max_output_tokens: config
            .max_output_tokens
            .unwrap_or(local::DEFAULT_MAX_OUTPUT_TOKENS),
        checkpoints: checkpoints.clone(),
        offline: args.offline,
        code_mode: args.code_mode || args.code_mode_wasm.is_some(),
        code_mode_wasm: args.code_mode_wasm.clone(),
        wasm_plugin_dir: args.wasm_plugin_dir.clone(),
        wasm_plugins: config.wasm_plugins.clone(),
        ruza_home: Some(home.clone()),
        context_tokens: config.context_tokens,
        compact_at_tokens: config.compact_at_tokens,
        fallback_models: config.fallback_models.clone(),
        titles: !args.one_shot && config.titles.unwrap_or(true),
        output_schema: args.output_schema.clone(),
    };
    let mut registry = ruza::Registry::new();
    let empty_mcp = BTreeMap::new();
    let mcp_servers = if enable_mcp {
        &config.mcp_servers
    } else {
        &empty_mcp
    };
    let registered = local::register_coding_agents(
        &mut registry,
        &workspace,
        &settings,
        &extra_models,
        mcp_servers,
    )
    .await?;
    let server = local::LocalServer::start(&database, registry).await?;
    let context_chars = config
        .context_chars
        .unwrap_or(DEFAULT_CONTEXT_CHARS)
        .max(10_000);
    // A server that summarizes conversations itself needs no client-side compaction.
    let compact_at_chars = match config.compact_at_chars {
        _ if registered.compaction => None,
        Some(0) => None,
        Some(limit) => Some(limit),
        None => Some(context_chars / 4 * 3),
    };
    let undo: Option<ruza_tui::worker::UndoHook> = checkpoints.map(|checkpoints| {
        let workspace = workspace.clone();
        std::sync::Arc::new(move |run_id: &str| {
            checkpoints
                .undo(&workspace, run_id)
                .map_err(|error| error.to_string())
        }) as ruza_tui::worker::UndoHook
    });
    let label = format!(
        "{model} · {} · sandbox {}",
        approval.as_str(),
        sandbox.label()
    );
    let mut notices = discovery_notices;
    notices.extend(registered.notices);
    if registered.agents.len() > 1 && registered.agents.len() <= 5 {
        let others: Vec<String> = registered.agents[1..]
            .iter()
            .map(|(id, model)| format!("{model} ({id})"))
            .collect();
        notices.push(format!("Also available with /model: {}", others.join(", ")));
    } else if registered.agents.len() > 5 {
        notices.push(format!(
            "{} models available; type /model to browse and switch.",
            registered.agents.len()
        ));
    }
    Ok(Connection {
        client: server.client.clone(),
        local: Some(server),
        local_execution: true,
        label,
        workspace: Some(match ruza_tools::project_instructions(&workspace) {
            Some((name, _)) => format!("{} · {name} loaded", tilde(workspace.root())),
            None => tilde(workspace.root()),
        }),
        context_window: Some(ruza_client::ContextWindow {
            last_messages: 1_000,
            max_chars: context_chars,
        }),
        compact_at_chars,
        undo,
        notices,
    })
}

fn print_thread(thread: &ruza_client::Thread, json: bool) -> Result<(), String> {
    if json {
        let rendered = serde_json::to_string_pretty(thread).map_err(|error| error.to_string())?;
        println!("{rendered}");
    } else {
        println!("{}  {}", thread.id, thread.title);
    }
    Ok(())
}

/// Connects to `--server` when given, or opens an instant keyless admin server on the project
/// database without requiring a configured model, API key or MCP connection.
async fn connect_admin(args: &SessionArgs) -> Result<Connection, String> {
    if let Some(server) = &args.server {
        return connect_remote(server, args.token.as_deref());
    }
    let home = config::home()?;
    let workspace = resolve_workspace(args)?;
    let database = config::project_database(&home, workspace.root());
    let server = local::LocalServer::start_admin(&database).await?;
    Ok(Connection {
        client: server.client.clone(),
        local: Some(server),
        local_execution: false,
        label: "admin".into(),
        workspace: Some(tilde(workspace.root())),
        context_window: None,
        compact_at_chars: None,
        undo: None,
        notices: Vec::new(),
    })
}

/// Connects for `ruza resolve`: uses `--server` when given, registers local coding tools/agents
/// when a local model or `--offline` is available, and falls back to keyless `start_admin` when
/// no model or API key is configured.
async fn connect_for_resolve(args: &SessionArgs) -> Result<Connection, String> {
    if args.server.is_some() {
        return connect_admin(args).await;
    }
    match connect_with_options(args, false).await {
        Ok(connection) => Ok(connection),
        Err(error) if error.starts_with("cannot open sessions at ") => Err(error),
        Err(_) => connect_admin(args).await,
    }
}

fn tilde(path: &Path) -> String {
    let text = path.display().to_string();
    match std::env::var("HOME") {
        Ok(home) if !home.is_empty() && text.starts_with(&home) => {
            format!("~{}", &text[home.len()..])
        }
        _ => text,
    }
}

async fn interactive(
    args: SessionArgs,
    start: StartMode,
    prompt: Option<String>,
) -> Result<(), String> {
    let connection = connect(&args).await?;
    let options = ruza_tui::Options {
        label: connection.label.clone(),
        workspace: connection.workspace.clone(),
        agent: args.agent.clone().or_else(|| {
            connection
                .local
                .as_ref()
                .map(|_| local::AGENT_ID.to_owned())
        }),
        start,
        prompt,
        context_window: connection.context_window.clone(),
        compact_at_chars: connection.compact_at_chars,
        undo: connection.undo.clone(),
        commands: prompt_commands(&args),
        notices: connection.notices.clone(),
    };
    let result = ruza_tui::run(connection.client.clone(), options).await;
    connection.close().await;
    result.map_err(|error| format!("terminal error: {error}"))
}

async fn handle_sessions(
    args: SessionArgs,
    archived: bool,
    json: bool,
    action: Option<SessionsCommand>,
) -> Result<(), String> {
    match action {
        None => list_sessions(args, archived, json).await,
        Some(SessionsCommand::Rename { session, id, title }) => {
            let merged = args.merge(&session);
            let new_title = title.join(" ");
            if new_title.trim().is_empty() {
                return Err("session title must not be empty".into());
            }
            let connection = connect_admin(&merged).await?;
            let result = connection
                .client
                .update_thread(
                    &id,
                    ThreadPatch {
                        title: Some(new_title),
                        archived: None,
                    },
                )
                .await;
            connection.close().await;
            let updated = result.map_err(|error| format!("cannot rename session {id}: {error}"))?;
            print_thread(&updated, json)
        }
        Some(SessionsCommand::Archive {
            session,
            id,
            unarchive,
        }) => {
            let merged = args.merge(&session);
            let connection = connect_admin(&merged).await?;
            let result = connection
                .client
                .update_thread(
                    &id,
                    ThreadPatch {
                        title: None,
                        archived: Some(!unarchive),
                    },
                )
                .await;
            connection.close().await;
            let updated = result.map_err(|error| {
                let verb = if unarchive { "unarchive" } else { "archive" };
                format!("cannot {verb} session {id}: {error}")
            })?;
            if json {
                let rendered =
                    serde_json::to_string_pretty(&updated).map_err(|error| error.to_string())?;
                println!("{rendered}");
            } else {
                let state = if updated.archived {
                    "archived"
                } else {
                    "active"
                };
                println!("{}  {} ({state})", updated.id, updated.title);
            }
            Ok(())
        }
        Some(SessionsCommand::Fork { session, id }) => {
            let connection = connect_admin(&args.merge(&session)).await?;
            let result = connection.client.fork_thread(&id, None).await;
            connection.close().await;
            let thread = result.map_err(|error| format!("cannot fork session {id}: {error}"))?;
            print_thread(&thread, json)
        }
        Some(SessionsCommand::Export { session, id }) => {
            let connection = connect_admin(&args.merge(&session)).await?;
            let result = connection.client.export_thread(&id).await;
            connection.close().await;
            let export = result.map_err(|error| format!("cannot export session {id}: {error}"))?;
            println!("{export}");
            Ok(())
        }
        Some(SessionsCommand::Import { session, file }) => {
            let read = if file == Path::new("-") {
                std::io::read_to_string(std::io::stdin())
            } else {
                std::fs::read_to_string(&file)
            };
            let export =
                read.map_err(|error| format!("cannot read {}: {error}", file.display()))?;
            let export: serde_json::Value = serde_json::from_str(&export)
                .map_err(|error| format!("{} holds no session: {error}", file.display()))?;
            let left_out: Vec<String> =
                serde_json::from_value(export["documents_left_out"].clone()).unwrap_or_default();
            let connection = connect_admin(&args.merge(&session)).await?;
            let result = connection.client.import_thread(export, None).await;
            connection.close().await;
            let thread = result.map_err(|error| format!("cannot import the session: {error}"))?;
            if !left_out.is_empty() {
                eprintln!(
                    "documents are not part of an export; add them again: {}",
                    left_out.join(", ")
                );
            }
            print_thread(&thread, json)
        }
        Some(SessionsCommand::Delete { session, id, yes }) => {
            let merged = args.merge(&session);
            let connection = connect_admin(&merged).await?;
            let result = delete_session(&connection, &merged, &id, yes).await;
            connection.close().await;
            if result? {
                if json {
                    println!("{}", serde_json::json!({"id": id, "deleted": true}));
                } else {
                    println!("{id}  deleted");
                }
            }
            Ok(())
        }
    }
}

/// Cancels what has not ended in a session and returns all its runs.
async fn stop_runs(client: &ApiClient, thread: &str) -> Result<Vec<Run>, String> {
    let failed = |error| format!("cannot stop the runs of session {thread}: {error}");
    let ended = |run: &Run| {
        matches!(
            run.status.as_str(),
            "success" | "failed" | "canceled" | "tripwire"
        )
    };
    let mut runs = client.runs(Some(thread)).await.map_err(failed)?;
    for run in runs.iter().filter(|run| !ended(run)) {
        client.cancel(&run.id).await.map_err(failed)?;
    }
    for _ in 0..50 {
        if runs.iter().all(ended) {
            break;
        }
        runs = client.runs(Some(thread)).await.map_err(failed)?;
        // Only a person can tell whether an interrupted command had an effect.
        if let Some(run) = runs.iter().find(|run| !run.unknown_calls.is_empty()) {
            return Err(format!(
                "a command of session {thread} was interrupted and nobody knows whether it had an effect; \
                 look at it with `ruza resolve {0}`, settle it with `ruza resolve {0} --failed --end`, \
                 then delete the session",
                run.id
            ));
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    Ok(runs)
}

/// Returns false when the user thought better of it.
async fn delete_session(
    connection: &Connection,
    args: &SessionArgs,
    id: &str,
    yes: bool,
) -> Result<bool, String> {
    let failed = |error| format!("cannot delete session {id}: {error}");
    let thread = connection.client.thread(id).await.map_err(failed)?;
    if !yes {
        if !std::io::IsTerminal::is_terminal(&std::io::stdin()) {
            return Err("deleting a session cannot be undone; pass --yes to confirm".into());
        }
        eprint!("Delete \"{}\" for good? [y/N] ", thread.title);
        let mut answer = String::new();
        std::io::stdin()
            .read_line(&mut answer)
            .map_err(|error| format!("cannot read the answer: {error}"))?;
        if !matches!(answer.trim(), "y" | "Y" | "yes") {
            return Ok(false);
        }
    }
    let runs = stop_runs(&connection.client, id).await?;
    connection.client.delete_thread(id).await.map_err(failed)?;
    if connection.local.is_some() {
        let workspace = resolve_workspace(args)?;
        let database = config::project_database(&config::home()?, workspace.root());
        let copies = database.with_file_name("checkpoints");
        if copies.is_dir() {
            let copies = ruza_tools::Checkpoints::new(copies).map_err(|error| error.to_string())?;
            for run in runs {
                copies.forget(&run.id).map_err(|error| {
                    format!("the session is deleted, but not its undo copies: {error}")
                })?;
            }
        }
    }
    Ok(true)
}

async fn list_sessions(args: SessionArgs, archived: bool, json: bool) -> Result<(), String> {
    let connection = connect_admin(&args).await?;
    let result = connection.client.threads_filtered(Some(archived)).await;
    let workspace = connection.workspace.clone();
    connection.close().await;
    let mut threads = result.map_err(|error| format!("cannot list sessions: {error}"))?;
    threads.reverse();
    if json {
        let rendered = serde_json::to_string_pretty(&threads).map_err(|error| error.to_string())?;
        println!("{rendered}");
        return Ok(());
    }
    if threads.is_empty() {
        match (archived, workspace) {
            (true, Some(workspace)) => println!("No archived sessions in {workspace}."),
            (true, None) => println!("No archived sessions."),
            (false, Some(workspace)) => println!("No sessions yet in {workspace}."),
            (false, None) => println!("No sessions yet."),
        }
        return Ok(());
    }
    for thread in threads {
        println!("{}  {}", thread.id, thread.title);
    }
    Ok(())
}

/// Explains a refused reconciliation, and how to settle a run whose agent is not available any more.
fn resolve_error(call_id: &str, run_id: &str, end: bool, error: &ruza_client::ApiError) -> String {
    let mut message = format!("cannot resolve {call_id} on {run_id}: {error}");
    if !end && matches!(error, ruza_client::ApiError::Http { status: 409, .. }) {
        message.push_str(
            "\nA run continues only with the agent it started with: the same --model, approval and \
             sandbox options, and the same project instructions. If those changed, add --end to \
             record the result and end the run; the session can then go on.",
        );
    }
    message
}

async fn resolve_unknown(resolve: ResolveArgs) -> Result<(), String> {
    let ResolveArgs {
        session: args,
        id,
        call_id,
        failed,
        output,
        message,
        end,
        json,
    } = resolve;
    if end && !failed && output.is_none() {
        return Err("--end records a result; add --failed or --output '<JSON>'".into());
    }
    let resolution = if failed {
        Some(Resolution::Failed {
            error: ErrorBody {
                code: "tool_failure".into(),
                message: message
                    .unwrap_or_else(|| "Tool call marked as failed by operator.".into()),
            },
        })
    } else if let Some(raw_output) = output {
        let parsed: serde_json::Value = serde_json::from_str(&raw_output)
            .map_err(|error| format!("invalid --output JSON: {error}"))?;
        Some(Resolution::Completed { output: parsed })
    } else {
        None
    };

    let Some(resolution) = resolution else {
        // Inspection mode (`ruza resolve` or `ruza resolve <id>` without `--failed`/`--output`).
        let connection = connect_admin(&args).await?;
        let result = inspect_unknown_runs(&connection.client, id.as_deref()).await;
        connection.close().await;
        let runs = result?;
        if json {
            let rendered =
                serde_json::to_string_pretty(&runs).map_err(|error| error.to_string())?;
            println!("{rendered}");
            return Ok(());
        }
        if runs.is_empty() {
            println!("No interrupted outcome_unknown calls.");
            return Ok(());
        }
        for run in &runs {
            println!(
                "{}  session {}  status {}",
                run.id, run.thread_id, run.status
            );
            for call in &run.unknown_calls {
                println!(
                    "  call {}  tool {}@{}  input {}",
                    call.call_id, call.tool_id, call.definition_version, call.input
                );
                println!(
                    "  reconcile: ruza resolve {} {} --failed   (or --output '<JSON>', with --end to stop there)",
                    run.id, call.call_id
                );
            }
        }
        return Ok(());
    };

    let connection = if end {
        connect_admin(&args).await?
    } else {
        connect_for_resolve(&args).await?
    };
    let result = async {
        let run = match id.as_deref() {
            Some(id) if id.starts_with("thr_") => {
                find_unknown_run_in_thread(&connection.client, id).await?
            }
            Some(id) => match connection.client.run(id).await {
                Ok(run) => run,
                Err(_) => find_unknown_run_in_thread(&connection.client, id)
                    .await
                    .map_err(|_| format!("run or session {id} was not found"))?,
            },
            None => {
                let mut candidates = inspect_unknown_runs(&connection.client, None).await?;
                match candidates.len() {
                    0 => return Err("no interrupted outcome_unknown runs found".into()),
                    1 => candidates.remove(0),
                    count => {
                        let ids: Vec<String> = candidates.into_iter().map(|run| run.id).collect();
                        return Err(format!(
                            "found {count} outcome_unknown runs; pass RUN_ID explicitly: {}",
                            ids.join(", ")
                        ));
                    }
                }
            }
        };
        if run.status != "outcome_unknown" && call_id.is_none() {
            return Err(format!(
                "run {} has status {} (expected outcome_unknown)",
                run.id, run.status
            ));
        }
        let target_call_id = match call_id {
            Some(explicit) => explicit,
            None => match run.unknown_calls.as_slice() {
                [] => return Err(format!("run {} has no unknown tool calls", run.id)),
                [only] => only.call_id.clone(),
                many => {
                    let choices: Vec<String> = many
                        .iter()
                        .map(|call| format!("{} ({})", call.call_id, call.tool_id))
                        .collect();
                    return Err(format!(
                        "run {} has {} unknown calls; pass CALL_ID explicitly: {}",
                        run.id,
                        many.len(),
                        choices.join(", ")
                    ));
                }
            },
        };
        if end {
            // A durable stop first: the recorded result must not start the run again.
            connection
                .client
                .cancel(&run.id)
                .await
                .map_err(|error| format!("cannot end run {}: {error}", run.id))?;
        }
        let mut updated = connection
            .client
            .resolve(&run.id, &target_call_id, resolution)
            .await
            .map_err(|error| resolve_error(&target_call_id, &run.id, end, &error))?;
        if connection.local_execution {
            while matches!(updated.status.as_str(), "running" | "waiting" | "queued") {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                updated =
                    connection.client.run(&run.id).await.map_err(|error| {
                        format!("cannot follow reconciled run {}: {error}", run.id)
                    })?;
            }
        }
        Ok((updated, target_call_id))
    }
    .await;
    connection.close().await;

    let (updated, resolved_call_id) = result?;
    if json {
        let rendered = serde_json::to_string_pretty(&updated).map_err(|error| error.to_string())?;
        println!("{rendered}");
    } else {
        println!(
            "{}  {} (resolved {})",
            updated.id, updated.status, resolved_call_id
        );
    }
    Ok(())
}

async fn inspect_unknown_runs(
    client: &ApiClient,
    filter_id: Option<&str>,
) -> Result<Vec<ruza_client::Run>, String> {
    if let Some(id) = filter_id {
        if id.starts_with("thr_") {
            let runs = client
                .runs(Some(id))
                .await
                .map_err(|error| format!("cannot load runs for session {id}: {error}"))?;
            return Ok(runs
                .into_iter()
                .filter(|run| run.status == "outcome_unknown")
                .collect());
        }
        match client.run(id).await {
            Ok(run) if run.status == "outcome_unknown" => return Ok(vec![run]),
            Ok(_) => return Ok(Vec::new()),
            Err(_) => {
                let runs = client
                    .runs(Some(id))
                    .await
                    .map_err(|_| format!("run or session {id} was not found"))?;
                return Ok(runs
                    .into_iter()
                    .filter(|run| run.status == "outcome_unknown")
                    .collect());
            }
        }
    }
    let runs = client
        .runs(None)
        .await
        .map_err(|error| format!("cannot load runs: {error}"))?;
    Ok(runs
        .into_iter()
        .filter(|run| run.status == "outcome_unknown")
        .collect())
}

async fn find_unknown_run_in_thread(
    client: &ApiClient,
    thread_id: &str,
) -> Result<ruza_client::Run, String> {
    let thread = client
        .thread(thread_id)
        .await
        .map_err(|error| format!("cannot load session {thread_id}: {error}"))?;
    let runs = client
        .runs(Some(&thread.id))
        .await
        .map_err(|error| format!("cannot load runs for session {}: {error}", thread.id))?;
    runs.into_iter()
        .rfind(|run| run.status == "outcome_unknown")
        .ok_or_else(|| format!("session {} has no outcome_unknown run", thread.id))
}

#[derive(Serialize)]
struct DoctorReport {
    config: DoctorConfig,
    workspace: DoctorWorkspace,
    sandbox: DoctorSandbox,
    model: DoctorModel,
    mcp: DoctorMcp,
}

#[derive(Serialize)]
struct DoctorConfig {
    home: Option<String>,
    path: Option<String>,
    exists: bool,
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[derive(Serialize)]
struct DoctorWorkspace {
    root: Option<String>,
    valid: bool,
    instruction_file: Option<&'static str>,
    agents_md: bool,
    ruza_md: bool,
    database: Option<String>,
    database_exists: bool,
    lock: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[derive(Serialize)]
struct DoctorSandbox {
    configured: String,
    backend: &'static str,
    available: bool,
    detail: String,
}

#[derive(Serialize)]
struct DoctorModel {
    configured: Option<String>,
    base_url: Option<String>,
    ready: bool,
    status: String,
    subagents: bool,
    max_subagents: usize,
    credentials: BTreeMap<String, bool>,
}

#[derive(Serialize)]
struct DoctorMcp {
    feature_enabled: bool,
    count: usize,
    servers: Vec<String>,
}

const DOCTOR_CREDENTIAL_VARS: &[&str] = &[
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "GEMINI_API_KEY",
    "DEEPSEEK_API_KEY",
    "OPENROUTER_API_KEY",
    "MINIMAX_API_KEY",
    "GROQ_API_KEY",
    "MISTRAL_API_KEY",
    "XAI_API_KEY",
    "OLLAMA_API_KEY",
    "RUZA_API_KEY",
];

async fn list_models(args: ModelsArgs) -> Result<(), String> {
    let loaded_config = config::home()
        .ok()
        .and_then(|home| config::load(&home).ok())
        .unwrap_or_default();
    let base_url = args
        .session
        .base_url
        .clone()
        .or(loaded_config.base_url.clone());
    let provider = args.provider.clone().or_else(|| {
        args.session
            .model
            .as_deref()
            .or(loaded_config.model.as_deref())
            .and_then(models::provider_from_model_spec)
            .map(str::to_owned)
    });
    let mut result = models::discover(&models::DiscoveryRequest {
        provider,
        base_url,
        api_key: args.session.api_key.clone(),
    })
    .await?;

    if let Some(filter) = args
        .filter
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        let needle = filter.to_ascii_lowercase();
        result.models.retain(|item| {
            item.id.to_ascii_lowercase().contains(&needle)
                || item.qualified.to_ascii_lowercase().contains(&needle)
                || item
                    .name
                    .as_deref()
                    .is_some_and(|name| name.to_ascii_lowercase().contains(&needle))
        });
    }

    if args.json {
        let rendered = serde_json::to_string_pretty(&result).map_err(|error| error.to_string())?;
        println!("{rendered}");
        return Ok(());
    }

    if result.models.is_empty() {
        println!(
            "No models found at {} (provider: {}).",
            result.endpoint, result.provider
        );
        return Ok(());
    }

    println!(
        "Discovered {} model{} from {} (provider: {}):",
        result.models.len(),
        if result.models.len() == 1 { "" } else { "s" },
        result.endpoint,
        result.provider
    );
    for model in &result.models {
        match (&model.name, &model.owned_by) {
            (Some(name), Some(owner)) => {
                println!("  {}  ({name}, {owner})", model.qualified);
            }
            (Some(name), None) => println!("  {}  ({name})", model.qualified),
            (None, Some(owner)) => println!("  {}  ({owner})", model.qualified),
            (None, None) => println!("  {}", model.qualified),
        }
    }
    Ok(())
}

fn doctor(args: SessionArgs, json_output: bool) -> Result<(), String> {
    let (home_path, config_report, loaded_config) = match config::home() {
        Ok(home) => {
            let path = home.join("config.toml");
            let exists = path.is_file();
            match config::load(&home) {
                Ok(parsed) => (
                    Some(home.clone()),
                    DoctorConfig {
                        home: Some(home.display().to_string()),
                        path: Some(path.display().to_string()),
                        exists,
                        status: if exists { "ok" } else { "missing" },
                        error: None,
                    },
                    parsed,
                ),
                Err(error) => (
                    Some(home.clone()),
                    DoctorConfig {
                        home: Some(home.display().to_string()),
                        path: Some(path.display().to_string()),
                        exists,
                        status: "invalid",
                        error: Some(error),
                    },
                    config::Config::default(),
                ),
            }
        }
        Err(error) => (
            None,
            DoctorConfig {
                home: None,
                path: None,
                exists: false,
                status: "error",
                error: Some(error),
            },
            config::Config::default(),
        ),
    };

    let workspace_report = match resolve_workspace(&args) {
        Ok(workspace) => {
            let root = workspace.root();
            let instruction_file =
                ruza_tools::project_instructions(&workspace).map(|(name, _)| name);
            let agents_md = root.join("AGENTS.md").is_file();
            let ruza_md = root.join("RUZA.md").is_file();
            let database = home_path
                .as_deref()
                .map(|home| config::project_database(home, root));
            let database_exists = database.as_deref().is_some_and(Path::is_file);
            let lock = database.as_deref().map_or("free", probe_database_lock);
            DoctorWorkspace {
                root: Some(root.display().to_string()),
                valid: true,
                instruction_file,
                agents_md,
                ruza_md,
                database: database.map(|db| db.display().to_string()),
                database_exists,
                lock,
                error: None,
            }
        }
        Err(error) => DoctorWorkspace {
            root: args.workspace.as_ref().map(|p| p.display().to_string()),
            valid: false,
            instruction_file: None,
            agents_md: false,
            ruza_md: false,
            database: None,
            database_exists: false,
            lock: "free",
            error: Some(error),
        },
    };

    let configured_sandbox = match resolve_sandbox(&args, &loaded_config) {
        Ok(sandbox) => sandbox.label().to_owned(),
        Err(error) => format!("invalid ({error})"),
    };
    let (backend, available, detail) = probe_os_sandbox();
    let sandbox_report = DoctorSandbox {
        configured: configured_sandbox,
        backend,
        available,
        detail,
    };

    let mut credentials = BTreeMap::new();
    for name in DOCTOR_CREDENTIAL_VARS {
        let configured = std::env::var_os(name).is_some_and(|val| !val.is_empty());
        credentials.insert((*name).to_owned(), configured);
    }
    let effective_base_url = args
        .base_url
        .clone()
        .or_else(|| loaded_config.base_url.clone());
    let effective_model = if args.offline {
        Some(local::OFFLINE_MODEL_ID.to_owned())
    } else {
        args.model.clone().or_else(|| loaded_config.model.clone())
    };
    let (model_ready, model_status) = if args.offline {
        (true, "offline scripted model ready".to_owned())
    } else if effective_model
        .as_deref()
        .is_none_or(models::is_auto_model_spec)
        && models::has_auto_discovery_hint(
            effective_model.as_deref(),
            effective_base_url.as_deref(),
        )
    {
        let inferred_provider = effective_model
            .as_deref()
            .and_then(models::provider_from_model_spec)
            .map(str::to_owned);
        match models::resolve_discovery_target(&models::DiscoveryRequest {
            provider: inferred_provider,
            base_url: effective_base_url.clone(),
            api_key: args.api_key.clone(),
        }) {
            Ok((provider, url, _)) => {
                (true, format!("auto-discovery ready ({provider} via {url})"))
            }
            Err(reason) => (false, reason),
        }
    } else if let Some(model) = &effective_model {
        match local::resolve_routed_model_with_key(
            model,
            effective_base_url.as_deref(),
            args.api_key.as_deref(),
        ) {
            Ok(_) => (true, "ready".to_owned()),
            Err(reason) => (false, reason),
        }
    } else {
        (false, "no model configured".to_owned())
    };
    let subagents = !args.no_subagents && loaded_config.subagents.unwrap_or(true);
    let max_subagents = args
        .max_subagents
        .or(loaded_config.max_subagents)
        .unwrap_or(local::DEFAULT_MAX_SUBAGENTS)
        .clamp(1, local::MAX_SUBAGENTS_LIMIT);
    let model_report = DoctorModel {
        configured: effective_model,
        base_url: effective_base_url,
        ready: model_ready,
        status: model_status,
        subagents,
        max_subagents,
        credentials,
    };

    let mcp_servers: Vec<String> = loaded_config.mcp_servers.keys().cloned().collect();
    let mcp_report = DoctorMcp {
        feature_enabled: cfg!(feature = "mcp"),
        count: mcp_servers.len(),
        servers: mcp_servers,
    };

    let report = DoctorReport {
        config: config_report,
        workspace: workspace_report,
        sandbox: sandbox_report,
        model: model_report,
        mcp: mcp_report,
    };

    if json_output {
        let rendered = serde_json::to_string_pretty(&report).map_err(|error| error.to_string())?;
        println!("{rendered}");
        return Ok(());
    }

    println!("Ruza Doctor");
    println!();
    println!("Configuration:");
    println!(
        "  file:   {} ({})",
        report.config.path.as_deref().unwrap_or("<unavailable>"),
        report.config.status
    );
    if let Some(error) = &report.config.error {
        println!("  error:  {error}");
    }

    println!();
    println!("Workspace:");
    println!(
        "  root:   {}",
        report.workspace.root.as_deref().unwrap_or("<unavailable>")
    );
    println!(
        "  guide:  {}",
        report
            .workspace
            .instruction_file
            .unwrap_or("none (no AGENTS.md or RUZA.md)")
    );
    println!(
        "  store:  {} ({}, lock {})",
        report
            .workspace
            .database
            .as_deref()
            .unwrap_or("<unavailable>"),
        if report.workspace.database_exists {
            "exists"
        } else {
            "not created yet"
        },
        report.workspace.lock
    );
    if let Some(error) = &report.workspace.error {
        println!("  error:  {error}");
    }

    println!();
    println!("Command Sandbox:");
    println!("  policy:  {}", report.sandbox.configured);
    println!(
        "  engine:  {} ({})",
        report.sandbox.backend, report.sandbox.detail
    );

    println!();
    println!("Model & Credentials:");
    println!(
        "  model:     {} ({})",
        report.model.configured.as_deref().unwrap_or("<unset>"),
        report.model.status
    );
    if let Some(base_url) = &report.model.base_url {
        println!("  base_url:  {base_url}");
    }
    println!(
        "  subagents: {}",
        if report.model.subagents {
            format!(
                "enabled (explorer, reviewer; max {})",
                report.model.max_subagents
            )
        } else {
            "disabled".into()
        }
    );
    for (env_name, is_set) in &report.model.credentials {
        println!(
            "  {:<18} {}",
            env_name,
            if *is_set { "set" } else { "not set" }
        );
    }

    println!();
    println!("MCP Servers:");
    if report.mcp.servers.is_empty() {
        println!("  0 configured");
    } else {
        println!(
            "  {} configured: {}",
            report.mcp.count,
            report.mcp.servers.join(", ")
        );
    }
    Ok(())
}

fn probe_database_lock(database: &Path) -> &'static str {
    let mut lockfile = database.as_os_str().to_os_string();
    lockfile.push(".lockfile");
    let lockfile = PathBuf::from(lockfile);
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;
        if let Ok(file) = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&lockfile)
        {
            let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
            if rc != 0 {
                return "held";
            }
            unsafe {
                let _ = libc::flock(file.as_raw_fd(), libc::LOCK_UN);
            }
        }
    }
    #[cfg(not(unix))]
    let _ = lockfile;
    "free"
}

fn probe_os_sandbox() -> (&'static str, bool, String) {
    #[cfg(target_os = "macos")]
    {
        let available = Path::new("/usr/bin/sandbox-exec").exists();
        let detail = if available {
            "Seatbelt (/usr/bin/sandbox-exec) available".into()
        } else {
            "Seatbelt (/usr/bin/sandbox-exec) not found".into()
        };
        ("seatbelt", available, detail)
    }
    #[cfg(target_os = "linux")]
    {
        const CREATE_RULESET_VERSION: u32 = 1;
        let abi = unsafe {
            libc::syscall(
                libc::SYS_landlock_create_ruleset,
                std::ptr::null::<u8>(),
                0usize,
                CREATE_RULESET_VERSION,
            )
        };
        if abi >= 1 {
            let scope = if abi >= 4 {
                "filesystem + TCP confinement"
            } else {
                "filesystem confinement"
            };
            (
                "landlock",
                true,
                format!("Landlock ABI v{abi} available ({scope})"),
            )
        } else {
            (
                "landlock",
                false,
                "Landlock is not available in this kernel".into(),
            )
        }
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        (
            "none",
            false,
            "OS command sandbox is not available on this platform".into(),
        )
    }
}
