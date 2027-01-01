//! MCP adapter. Connects only to caller-configured servers and registers only allowlisted tools.
//!
//! ```no_run
//! # async fn example() -> ruza::Result<()> {
//! use ruza::{Registry, mcp::{McpConnection, StdioConfig}};
//! use std::time::Duration;
//! let connection = McpConnection::connect(StdioConfig {
//!     namespace: "local".into(),
//!     command: "/path/to/configured-mcp-server".into(),
//!     args: vec![], allowed_tools: vec!["lookup".into()],
//!     timeout: Duration::from_secs(10),
//! }).await?;
//! let mut registry = Registry::new();
//! connection.register_tools(&mut registry, "server-v1")?;
//! # Ok(())
//! # }
//! ```
//!
//! Imported tools require approval by default; calls are dispatched only after the runtime persists approval and `started` state.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use rmcp::{
    ServiceExt,
    model::CallToolRequestParams,
    service::{ClientLifecycleMode, ClientServiceExt, RoleClient, RunningService},
    transport::TokioChildProcess,
};
use serde_json::{Value, json};
use tokio::process::Command;

use crate::{Error, Registry, Result, ToolDefinition};

mod read;
pub use read::McpReadPolicy;

/// MCP service mountable directly onto Axum/Tower; authentication is provided by the host router.
pub type McpHttpService = rmcp::transport::streamable_http_server::StreamableHttpService<
    McpServer,
    rmcp::transport::streamable_http_server::session::local::LocalSessionManager,
>;
pub use rmcp::transport::streamable_http_server::StreamableHttpServerConfig as McpHttpConfig;

/// Explicitly specifies the executable, arguments, and remote tools allowed to be registered.
/// `allowed_tools` may be `["*"]` to allow every tool the server lists when connecting.
#[derive(Clone, Debug)]
pub struct StdioConfig {
    pub namespace: String,
    pub command: String,
    pub args: Vec<String>,
    pub allowed_tools: Vec<String>,
    pub timeout: Duration,
}

/// HTTP connections take caller-provided URLs and headers; credentials never appear in debug output.
#[derive(Clone)]
pub struct HttpConfig {
    pub namespace: String,
    pub url: String,
    pub headers: std::collections::HashMap<String, String>,
    pub allowed_tools: Vec<String>,
    pub timeout: Duration,
}

/// A server's request for input from the user while one of its tools runs (MCP elicitation).
#[derive(Clone, Debug, PartialEq)]
pub struct ElicitationRequest {
    /// Namespace of the server that asks.
    pub server: String,
    /// What the server wants, for a person to read.
    pub message: String,
    /// JSON Schema the answer must follow.
    pub schema: Value,
}

/// The answer to an [`ElicitationRequest`].
#[derive(Clone, Debug, PartialEq)]
pub enum ElicitationResponse {
    /// The user answered; the value follows the requested schema.
    Accept(Value),
    /// The user explicitly refused.
    Decline,
    /// The user dismissed the request without choosing.
    Cancel,
}

/// Host callback that asks a person and returns the answer.
///
/// The server's tool call stays open while it waits, so the connection timeout bounds how long a
/// person has to answer. If the process stops meanwhile, the tool call follows the usual rule for
/// calls without a result and becomes `outcome_unknown`.
pub type ElicitationHandler = Arc<
    dyn Fn(ElicitationRequest) -> futures::future::BoxFuture<'static, ElicitationResponse>
        + Send
        + Sync,
>;

/// Something a server reported about its resources.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResourceEvent {
    /// A subscribed resource changed; read it again for the new content.
    Updated { uri: String },
    /// The server's resource list changed.
    ListChanged,
}

/// Client behavior for a connection.
#[derive(Clone, Default)]
pub struct McpClientOptions {
    /// Answers elicitation requests; without one the client does not offer elicitation and
    /// servers cannot ask.
    pub elicitation: Option<ElicitationHandler>,
}

impl McpClientOptions {
    pub fn with_elicitation(mut self, handler: ElicitationHandler) -> Self {
        self.elicitation = Some(handler);
        self
    }
}

/// The client side of a session: elicitation answers and resource notifications.
#[derive(Clone)]
struct ClientSide {
    namespace: String,
    elicitation: Option<ElicitationHandler>,
    events: tokio::sync::broadcast::Sender<ResourceEvent>,
}

impl rmcp::ClientHandler for ClientSide {
    fn get_info(&self) -> rmcp::model::ClientConfig {
        let mut info = rmcp::model::ClientConfig::default();
        if self.elicitation.is_some() {
            let mut elicitation = rmcp::model::ElicitationCapability::new();
            elicitation.form = Some(rmcp::model::FormElicitationCapability::new());
            info.capabilities.elicitation = Some(elicitation);
        }
        info
    }

    async fn create_elicitation(
        &self,
        request: rmcp::model::ElicitRequestParams,
        _context: rmcp::service::RequestContext<RoleClient>,
    ) -> std::result::Result<rmcp::model::ElicitResult, rmcp::ErrorData> {
        use rmcp::model::{ElicitResult, ElicitationAction};
        let (
            Some(handler),
            rmcp::model::ElicitRequestParams::FormElicitationParams {
                message,
                requested_schema,
                ..
            },
        ) = (&self.elicitation, request)
        else {
            return Ok(ElicitResult::new(ElicitationAction::Decline));
        };
        let answer = handler(ElicitationRequest {
            server: self.namespace.clone(),
            message,
            schema: serde_json::to_value(requested_schema).unwrap_or(Value::Null),
        })
        .await;
        Ok(match answer {
            ElicitationResponse::Accept(content) => {
                let mut result = ElicitResult::new(ElicitationAction::Accept);
                result.content = Some(content);
                result
            }
            ElicitationResponse::Decline => ElicitResult::new(ElicitationAction::Decline),
            ElicitationResponse::Cancel => ElicitResult::new(ElicitationAction::Cancel),
        })
    }

    async fn on_resource_updated(
        &self,
        params: rmcp::model::ResourceUpdatedNotificationParam,
        _context: rmcp::service::NotificationContext<RoleClient>,
    ) {
        let _ = self.events.send(ResourceEvent::Updated { uri: params.uri });
    }

    async fn on_resource_list_changed(
        &self,
        _context: rmcp::service::NotificationContext<RoleClient>,
    ) {
        let _ = self.events.send(ResourceEvent::ListChanged);
    }
}

impl ClientSide {
    fn new(namespace: &str, options: McpClientOptions) -> Self {
        Self {
            namespace: namespace.to_owned(),
            elicitation: options.elicitation,
            events: tokio::sync::broadcast::channel(64).0,
        }
    }

    /// Connects with the `initialize` handshake, and if the server refuses it, the way protocol
    /// version 2026-07-28 does without one. Servers that speak both are used as before.
    ///
    /// The second attempt gets its own transport: a refused one may be closed. If it fails too, the
    /// error is that of the first.
    async fn connect<T, E, A>(
        self,
        timeout: Duration,
        transport: impl Fn() -> Result<T>,
    ) -> Result<
        std::result::Result<
            RunningService<RoleClient, Self>,
            Box<rmcp::service::ClientInitializeError>,
        >,
    >
    where
        T: rmcp::transport::IntoTransport<RoleClient, E, A>,
        E: std::error::Error + Send + Sync + 'static,
    {
        let connect = async {
            let refused = match self.clone().serve(transport()?).await {
                Ok(service) => return Ok(Ok(service)),
                Err(error) => error,
            };
            let modern = ClientLifecycleMode::Discover {
                preferred_versions: vec![rmcp::model::ProtocolVersion::V_2026_07_28],
            };
            let service = self.serve_with_lifecycle(transport()?, modern).await;
            Ok(service.map_err(|_| Box::new(refused)))
        };
        tokio::time::timeout(timeout, connect)
            .await
            .map_err(|_| Error::Internal("MCP initialization timed out".into()))?
    }
}

/// Passes on what a listen subscription reports. When it ends without having been cancelled, opens
/// another one and reports the resource as changed, because a change may have been missed.
async fn report_changes(
    peer: rmcp::Peer<RoleClient>,
    mut subscription: rmcp::service::Subscription,
    uri: String,
    events: tokio::sync::broadcast::Sender<ResourceEvent>,
) {
    use rmcp::model::ServerNotification;
    const LONGEST_PAUSE: Duration = Duration::from_secs(30);
    loop {
        while let Ok(Some(notification)) = subscription.next().await {
            let event = match notification {
                ServerNotification::ResourceUpdatedNotification(notification) => {
                    ResourceEvent::Updated {
                        uri: notification.params.uri,
                    }
                }
                ServerNotification::ResourceListChangedNotification(_) => {
                    ResourceEvent::ListChanged
                }
                _ => continue,
            };
            let _ = events.send(event);
        }
        let mut pause = Duration::from_secs(1);
        subscription = loop {
            tokio::time::sleep(pause).await;
            if peer.is_transport_closed() {
                return;
            }
            match peer.listen(resource_filter(&uri)).await {
                Ok(subscription) => break subscription,
                Err(_) => pause = (pause * 2).min(LONGEST_PAUSE),
            }
        };
        let _ = events.send(ResourceEvent::Updated { uri: uri.clone() });
    }
}

fn resource_filter(uri: &str) -> rmcp::model::SubscriptionFilter {
    rmcp::model::SubscriptionFilter::builder()
        .resource_subscription(uri)
        .resources_list_changed()
        .build()
}

/// Holds an MCP session; dropping the last clone closes the transport and cleans up child processes.
#[derive(Clone)]
pub struct McpConnection {
    service: Arc<RunningService<RoleClient, ClientSide>>,
    events: tokio::sync::broadcast::Sender<ResourceEvent>,
    /// Open listen subscriptions by resource URI; aborting the task drops (cancels) it.
    listens: Arc<std::sync::Mutex<std::collections::HashMap<String, tokio::task::JoinHandle<()>>>>,
    tools: Vec<rmcp::model::Tool>,
    allowed: HashSet<String>,
    timeout: Duration,
    identity: String,
    namespace: String,
}

impl McpConnection {
    pub async fn connect(config: StdioConfig) -> Result<Self> {
        Self::connect_with(config, McpClientOptions::default()).await
    }

    /// [`Self::connect`] with client options such as an elicitation handler.
    pub async fn connect_with(config: StdioConfig, options: McpClientOptions) -> Result<Self> {
        if config.command.is_empty() || config.timeout.is_zero() {
            return Err(Error::Invalid(
                "MCP command and timeout cannot be empty".into(),
            ));
        }
        if config.namespace.is_empty()
            || !config.namespace.bytes().all(|c| c.is_ascii_alphanumeric())
        {
            return Err(Error::Invalid(
                "MCP namespace must be non-empty alphanumeric".into(),
            ));
        }
        let identity = serde_json::to_string(&(&config.command, &config.args))?;
        let client = ClientSide::new(&config.namespace, options);
        let transport = || {
            let mut command = Command::new(&config.command);
            command.args(&config.args);
            TokioChildProcess::new(command).map_err(|e| Error::Internal(e.to_string()))
        };
        let service = client
            .connect(config.timeout, transport)
            .await?
            .map_err(|e| Error::Internal(e.to_string()))?;
        Self::finish(
            service,
            config.namespace,
            identity,
            config.allowed_tools,
            config.timeout,
        )
        .await
    }

    /// Connects to an explicitly configured MCP server via Streamable HTTP.
    pub async fn connect_http(config: HttpConfig) -> Result<Self> {
        Self::connect_http_with(config, McpClientOptions::default()).await
    }

    /// [`Self::connect_http`] with client options such as an elicitation handler.
    pub async fn connect_http_with(config: HttpConfig, options: McpClientOptions) -> Result<Self> {
        if config.timeout.is_zero()
            || config.namespace.is_empty()
            || !config.namespace.bytes().all(|c| c.is_ascii_alphanumeric())
        {
            return Err(Error::Invalid("invalid MCP namespace or timeout".into()));
        }
        let url = reqwest::Url::parse(&config.url)
            .map_err(|_| Error::Invalid("invalid MCP URL".into()))?;
        if !matches!(url.scheme(), "http" | "https")
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err(Error::Invalid(
                "MCP URL must be an HTTP URL without embedded credentials".into(),
            ));
        }
        let mut headers = std::collections::HashMap::new();
        for (name, value) in config.headers {
            let name = reqwest::header::HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| Error::Invalid("invalid MCP header name".into()))?;
            let value = reqwest::header::HeaderValue::from_str(&value)
                .map_err(|_| Error::Invalid("invalid MCP header value".into()))?;
            headers.insert(name, value);
        }
        let mut transport_config =
            rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig::with_uri(
                config.url.clone(),
            )
            .custom_headers(headers);
        transport_config.reinit_on_expired_session = true;
        transport_config.session_recovery_timeout = config.timeout;
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| Error::Internal("failed to initialize MCP HTTP client".into()))?;
        let transport = || {
            Ok(rmcp::transport::StreamableHttpClientTransport::with_client(
                client.clone(),
                transport_config.clone(),
            ))
        };
        let service = ClientSide::new(&config.namespace, options)
            .connect(config.timeout, transport)
            .await?
            .map_err(|_| Error::Internal("MCP HTTP initialization failed".into()))?;
        Self::finish(
            service,
            config.namespace,
            config.url,
            config.allowed_tools,
            config.timeout,
        )
        .await
    }

    async fn finish(
        service: RunningService<RoleClient, ClientSide>,
        namespace: String,
        identity: String,
        allowed_tools: Vec<String>,
        timeout: Duration,
    ) -> Result<Self> {
        let tools = if allowed_tools.is_empty() {
            Vec::new()
        } else {
            tokio::time::timeout(timeout, service.list_all_tools())
                .await
                .map_err(|_| Error::Internal("MCP tool discovery timed out".into()))?
                .map_err(|_| Error::Internal("MCP tool discovery failed".into()))?
        };
        // `*` allows every tool the server lists at connection time; later additions stay hidden
        // until the caller reconnects and registers a new version.
        let allowed: HashSet<_> = if allowed_tools.iter().any(|name| name == "*") {
            tools.iter().map(|tool| tool.name.to_string()).collect()
        } else {
            allowed_tools.into_iter().collect()
        };
        for name in &allowed {
            if !tools.iter().any(|tool| tool.name == name.as_str()) {
                return Err(Error::NotFound(format!("MCP tool does not exist: {name}")));
            }
        }
        let events = service.service().events.clone();
        Ok(Self {
            service: Arc::new(service),
            events,
            listens: Arc::default(),
            tools,
            allowed,
            timeout,
            identity,
            namespace,
        })
    }

    /// Asks the server to report changes to `uri` as [`ResourceEvent::Updated`].
    ///
    /// Uses a listen subscription on servers that support one and the older
    /// `resources/subscribe` request otherwise. Servers with listen subscriptions report
    /// [`ResourceEvent::ListChanged`] only while there is one, and once for each.
    pub async fn subscribe_resource(&self, uri: &str) -> Result<()> {
        let listen = self.service.listen(resource_filter(uri));
        match tokio::time::timeout(self.timeout, listen).await {
            Ok(Ok(subscription)) => {
                let accepted = &subscription.acknowledged().resource_subscriptions;
                if !accepted.iter().flatten().any(|accepted| accepted == uri) {
                    return Err(Error::Conflict(
                        "MCP server refused the resource subscription".into(),
                    ));
                }
                let task = tokio::spawn(report_changes(
                    self.service.peer().clone(),
                    subscription,
                    uri.to_owned(),
                    self.events.clone(),
                ));
                if let Some(previous) = self.listens.lock().unwrap().insert(uri.to_owned(), task) {
                    previous.abort();
                }
                Ok(())
            }
            Err(_) => Err(Error::Internal("MCP subscription timed out".into())),
            Ok(Err(_)) => {
                #[allow(deprecated)]
                let legacy = self
                    .service
                    .subscribe(rmcp::model::SubscribeRequestParams::new(uri));
                tokio::time::timeout(self.timeout, legacy)
                    .await
                    .map_err(|_| Error::Internal("MCP subscription timed out".into()))?
                    .map_err(|_| {
                        Error::Conflict("MCP server refused the resource subscription".into())
                    })
            }
        }
    }

    /// Stops reporting changes to `uri`.
    pub async fn unsubscribe_resource(&self, uri: &str) -> Result<()> {
        if let Some(task) = self.listens.lock().unwrap().remove(uri) {
            task.abort();
            return Ok(());
        }
        #[allow(deprecated)]
        let legacy = self
            .service
            .unsubscribe(rmcp::model::UnsubscribeRequestParams::new(uri));
        tokio::time::timeout(self.timeout, legacy)
            .await
            .map_err(|_| Error::Internal("MCP unsubscription timed out".into()))?
            .map_err(|_| Error::Conflict("MCP server refused to end the subscription".into()))
    }

    /// Resource notifications from the server, from the moment of the call.
    pub fn resource_events(&self) -> tokio::sync::broadcast::Receiver<ResourceEvent> {
        self.events.subscribe()
    }

    /// Local tool identifiers (`<namespace>__<tool>`) that [`Self::register_tools`] registers.
    pub fn tool_ids(&self) -> Vec<String> {
        self.tools
            .iter()
            .filter(|tool| self.allowed.contains(tool.name.as_ref()))
            .map(|tool| format!("{}__{}", self.namespace, tool.name))
            .collect()
    }

    /// Registers allowlisted tools into the unified runtime; versions must be pinned by the caller and updated when remote definitions change.
    pub fn register_tools(&self, registry: &mut Registry, version: &str) -> Result<()> {
        self.register_tools_with_approval(registry, version, true)
    }

    /// Explicitly configures approval policy; callers should verify remote tool permissions before disabling approval.
    pub fn register_tools_with_approval(
        &self,
        registry: &mut Registry,
        version: &str,
        require_approval: bool,
    ) -> Result<()> {
        if version.is_empty() {
            return Err(Error::Invalid("MCP tool version cannot be empty".into()));
        }
        for tool in self
            .tools
            .iter()
            .filter(|t| self.allowed.contains(t.name.as_ref()))
        {
            let name = tool.name.to_string();
            let local_name = format!("{}__{}", self.namespace, name);
            if local_name.len() > 64
                || !name
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
            {
                return Err(Error::Invalid(format!(
                    "MCP tool name does not meet requirements: {name}"
                )));
            }
            let connection = self.clone();
            let tool_id = local_name.clone();
            let definition = ToolDefinition {
                id: local_name,
                title: None,
                request_context_schema: None,
                description: tool.description.as_deref().unwrap_or_default().to_owned(),
                version: format!(
                    "{version}:{}",
                    fingerprint(&self.identity, tool, require_approval)?
                ),
                input_schema: Value::Object((*tool.input_schema).clone()),
                output_schema: json!({}),
                require_approval,
                read_only: false,
                strict: false,
            };
            registry.register_dynamic_tool(definition, move |context, input| {
                let connection = connection.clone();
                let name = name.clone();
                async move {
                    let arguments = input.as_object().cloned().ok_or_else(|| Error::Invalid("MCP arguments must be an object".into()))?;
                    let call = connection.service.call_tool(CallToolRequestParams::new(name).with_arguments(arguments));
                    let result = tokio::select! {
                        _ = context.cancelled() => return Err(Error::Internal("MCP call cancelled, outcome unknown".into())),
                        result = tokio::time::timeout(connection.timeout, call) => result.map_err(|_| Error::Internal("MCP call timed out, outcome unknown".into()))?.map_err(|_| Error::Internal("MCP call failed, outcome unknown".into()))?,
                    };
                    if result.is_error == Some(true) {
                        return Err(Error::KnownToolFailure {
                            code: crate::ErrorCode::ExecutionError,
                            message: mcp_tool_error_message(&result),
                            retryable: false,
                        });
                    }
                    serde_json::to_value(result).map_err(Into::into)
                }
            })?;
            registry.set_model_text(&tool_id, mcp_model_text);
        }
        Ok(())
    }
}

/// Exposes explicitly permitted workflows and non-interactive agents over MCP; execution stays on the Runtime.
#[derive(Clone)]
pub struct McpServer {
    runtime: crate::Runtime,
    tools: Vec<rmcp::model::Tool>,
    targets: HashMap<String, crate::TargetKind>,
    timeout: Duration,
}

impl McpServer {
    /// Builds a local safe-default HTTP service without binding a listener; rejects requests carrying an `Origin` header.
    pub fn into_http_service(self) -> McpHttpService {
        self.into_http_service_with_config(McpHttpConfig::default().enforce_origin_validation())
    }

    /// Host explicitly configures hostnames, allowed origins, and shutdown token; authentication must still be enforced externally.
    /// An empty origin allowlist follows `rmcp`'s disabled-check semantics, in which case the host must validate `Origin`.
    pub fn into_http_service_with_config(self, config: McpHttpConfig) -> McpHttpService {
        McpHttpService::new(move || Ok(self.clone()), Default::default(), config)
    }

    pub fn new(runtime: crate::Runtime, workflows: &[String], timeout: Duration) -> Result<Self> {
        Self::with_agents_and_workflows(runtime, workflows, &[], timeout)
    }

    /// Exposes explicitly allowlisted non-interactive workflows and agents as MCP tools.
    pub fn with_agents_and_workflows(
        runtime: crate::Runtime,
        workflows: &[String],
        agents: &[String],
        timeout: Duration,
    ) -> Result<Self> {
        if timeout.is_zero() {
            return Err(Error::Invalid("MCP timeout cannot be empty".into()));
        }
        let catalog = runtime.inner.registry.catalog();
        let mut tools = Vec::new();
        let mut targets = HashMap::new();
        let mut seen = HashSet::new();
        for id in workflows {
            if !seen.insert(id.clone()) {
                return Err(Error::Invalid(format!("duplicate MCP workflow: {id}")));
            }
            let workflow = catalog
                .workflows
                .iter()
                .find(|w| &w.id == id)
                .ok_or_else(|| Error::NotFound(format!("workflow does not exist: {id}")))?;
            if runtime.workflow_requires_interaction(id)? {
                return Err(Error::Invalid(format!(
                    "MCP does not yet export workflows requiring user interaction: {id}"
                )));
            }
            let schema = workflow
                .input_schema
                .as_object()
                .cloned()
                .ok_or_else(|| Error::Invalid("MCP input schema must be an object".into()))?;
            if schema.get("type").and_then(Value::as_str) != Some("object") {
                return Err(Error::Invalid(
                    "MCP input schema must declare type object".into(),
                ));
            }
            tools.push(rmcp::model::Tool::new(
                id.clone(),
                workflow.description.clone(),
                schema,
            ));
            targets.insert(id.clone(), crate::TargetKind::Workflow);
        }
        let agent_schema = json!({
            "type": "object",
            "properties": {
                "prompt": { "type": "string" }
            },
            "required": ["prompt"]
        })
        .as_object()
        .expect("agent MCP input schema must be an object")
        .clone();
        for id in agents {
            if !seen.insert(id.clone()) {
                return Err(Error::Invalid(format!(
                    "duplicate or colliding MCP tool: {id}"
                )));
            }
            let agent = catalog
                .agents
                .iter()
                .find(|a| &a.id == id)
                .ok_or_else(|| Error::NotFound(format!("agent does not exist: {id}")))?;
            let agent_ref = crate::DefinitionRef {
                kind: crate::DefinitionKind::Agent,
                id: agent.id.clone(),
                version: agent.version.clone(),
            };
            if runtime.inner.registry.requires_interaction(&agent_ref)? {
                return Err(Error::Invalid(format!(
                    "MCP does not yet export agents requiring user interaction: {id}"
                )));
            }
            if let Some(definition) = runtime
                .inner
                .registry
                .agent_version(&agent.id, &agent.version)
            {
                for delegate in &definition.delegates {
                    if let crate::delegation::AgentAddress::Local { agent: child } =
                        &delegate.address
                        && runtime.inner.registry.requires_interaction(child)?
                    {
                        return Err(Error::Invalid(format!(
                            "MCP does not yet export agents requiring user interaction: {id}"
                        )));
                    }
                }
            }
            tools.push(rmcp::model::Tool::new(
                id.clone(),
                agent.description.clone(),
                agent_schema.clone(),
            ));
            targets.insert(id.clone(), crate::TargetKind::Agent);
        }
        Ok(Self {
            runtime,
            tools,
            targets,
            timeout,
        })
    }

    /// Serves over the current process's stdin/stdout until the connection closes.
    pub async fn serve_stdio(self) -> Result<()> {
        self.serve(rmcp::transport::stdio())
            .await
            .map_err(|e| Error::Internal(e.to_string()))?
            .waiting()
            .await
            .map_err(|e| Error::Internal(e.to_string()))?;
        Ok(())
    }
}

impl rmcp::ServerHandler for McpServer {
    fn get_info(&self) -> rmcp::model::ServerConfig {
        rmcp::model::ServerConfig::new(
            rmcp::model::ServerCapabilities::builder()
                .enable_tools()
                .build(),
        )
    }

    async fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        _context: rmcp::service::RequestContext<rmcp::service::RoleServer>,
    ) -> std::result::Result<rmcp::model::ListToolsResult, rmcp::model::ErrorData> {
        Ok(rmcp::model::ListToolsResult::with_all_items(
            self.tools.clone(),
        ))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: rmcp::service::RequestContext<rmcp::service::RoleServer>,
    ) -> std::result::Result<rmcp::model::CallToolResponse, rmcp::model::ErrorData> {
        let Some(target_kind) = self.targets.get(request.name.as_ref()).cloned() else {
            return Err(rmcp::model::ErrorData::invalid_params(
                "tool is not in allowlist",
                None,
            ));
        };
        let input = match target_kind {
            crate::TargetKind::Workflow => Value::Object(request.arguments.unwrap_or_default()),
            crate::TargetKind::Agent => {
                let prompt = request
                    .arguments
                    .as_ref()
                    .and_then(|args| args.get("prompt"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        rmcp::model::ErrorData::invalid_params(
                            "agent tool requires a string prompt",
                            None,
                        )
                    })?;
                Value::String(prompt.to_owned())
            }
        };
        let thread = self
            .runtime
            .create_thread(None, None)
            .await
            .map_err(|e| rmcp::model::ErrorData::internal_error(e.to_string(), None))?;
        let run = self
            .runtime
            .start(crate::StartRun::new(
                crate::runtime::typed_id(crate::runtime::IdKind::Request),
                thread.id,
                crate::Target::new(target_kind, request.name.into_owned()),
                input,
            ))
            .await
            .map_err(|e| rmcp::model::ErrorData::internal_error(e.to_string(), None))?;
        let result = async {
            let mut notifications = self.runtime.watch_run(&run.id);
            loop {
                let current = self.runtime.get_run(&run.id).await?;
                match current.status {
                    crate::RunStatus::Success => {
                        return Ok(current.output.unwrap_or(Value::Null));
                    }
                    crate::RunStatus::Suspended
                    | crate::RunStatus::OutcomeUnknown
                    | crate::RunStatus::Failed
                    | crate::RunStatus::Tripwire
                    | crate::RunStatus::Canceled => {
                        return Err(Error::Conflict(format!(
                            "run did not complete: {:?}, run ID: {}",
                            current.status, current.id
                        )));
                    }
                    _ => {
                        // Woken only by commits on this run; retain a 1s fallback poll.
                        tokio::select! {
                            _ = notifications.changed() => {},
                            _ = tokio::time::sleep(Duration::from_secs(1)) => {},
                        }
                    }
                }
            }
        };
        let result = tokio::time::timeout(self.timeout, result).await;
        let response = match result {
            Ok(Ok(value)) => rmcp::model::CallToolResult::structured(value),
            Ok(Err(error)) => {
                rmcp::model::CallToolResult::structured_error(json!({"error": error.to_string()}))
            }
            Err(_) => {
                let _ = self.runtime.cancel(&run.id).await;
                rmcp::model::CallToolResult::structured_error(
                    json!({"error":"timed out waiting for run; run may still be executing", "run_id":run.id}),
                )
            }
        };
        Ok(response.into())
    }
}

/// The model reads the texts of a result without the envelope around them. Results with pictures or
/// other data stay JSON.
fn mcp_model_text(output: &Value) -> Result<String> {
    let blocks = output["content"].as_array().map_or(&[][..], Vec::as_slice);
    let texts: Option<Vec<&str>> = blocks
        .iter()
        .map(|block| block["text"].as_str().filter(|_| block["type"] == "text"))
        .collect();
    match texts.map(|texts| texts.join("\n")) {
        Some(text) if !text.trim().is_empty() => Ok(text),
        _ => crate::registry::model_text(output),
    }
}

fn mcp_tool_error_message(result: &rmcp::model::CallToolResult) -> String {
    let text: String = result
        .content
        .iter()
        .filter_map(|block| block.as_text().map(|item| item.text.as_str()))
        .collect::<Vec<_>>()
        .join("\n");
    let raw = if !text.trim().is_empty() {
        text
    } else if let Some(structured) = &result.structured_content {
        structured.to_string()
    } else {
        "MCP tool returned an error".into()
    };
    let message: String = raw.chars().take(4096).collect();
    if message.trim().is_empty() {
        "MCP tool returned an error".into()
    } else {
        message
    }
}

fn fingerprint(identity: &str, tool: &rmcp::model::Tool, require_approval: bool) -> Result<String> {
    let input = serde_json::to_vec(&(identity, tool, require_approval))?;
    Ok(crate::digest::sha256_hex(input))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{RunStatus, Runtime, StartRun, Target, TargetKind, Workflow, WorkflowNode};
    use axum::response::IntoResponse;
    use rmcp::model::{
        CallToolResponse, CallToolResult, ContentBlock, ErrorData, ListToolsResult,
        PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool,
    };
    use rmcp::service::{RequestContext, RoleServer};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn the_model_reads_the_text_of_a_result() {
        let read = |result: CallToolResult| {
            mcp_model_text(&serde_json::to_value(result).unwrap()).unwrap()
        };
        let text = |text: &str| ContentBlock::text(text);
        let code = "let a = \"b\";\n";
        assert_eq!(read(CallToolResult::success(vec![text(code)])), code);
        assert_eq!(
            read(CallToolResult::success(vec![text("a"), text("b")])),
            "a\nb"
        );
        let picture = ContentBlock::image("AAAA", "image/png");
        let mixed = read(CallToolResult::success(vec![text("a"), picture]));
        assert!(mixed.starts_with('{') && mixed.contains("image/png"));
        assert!(read(CallToolResult::success(vec![])).starts_with('{'));
    }

    #[derive(Clone)]
    struct Remote {
        calls: Arc<AtomicUsize>,
        delay: Duration,
    }
    impl rmcp::ServerHandler for Remote {
        fn get_info(&self) -> ServerConfig {
            ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
        }
        async fn list_tools(
            &self,
            _: Option<PaginatedRequestParams>,
            _: RequestContext<RoleServer>,
        ) -> std::result::Result<ListToolsResult, ErrorData> {
            Ok(ListToolsResult::with_all_items(vec![Tool::new(
                "echo",
                "remote description",
                json!({"type":"object"}).as_object().unwrap().clone(),
            )]))
        }
        async fn call_tool(
            &self,
            _: CallToolRequestParams,
            _: RequestContext<RoleServer>,
        ) -> std::result::Result<CallToolResponse, ErrorData> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(self.delay).await;
            Ok(CallToolResult::structured(json!({"ok":true})).into())
        }
    }
    #[derive(Clone)]
    struct Asker;
    impl rmcp::ServerHandler for Asker {
        fn get_info(&self) -> ServerConfig {
            ServerConfig::new(
                ServerCapabilities::builder()
                    .enable_tools()
                    .enable_resources()
                    .build(),
            )
        }
        async fn list_tools(
            &self,
            _: Option<PaginatedRequestParams>,
            _: RequestContext<RoleServer>,
        ) -> std::result::Result<ListToolsResult, ErrorData> {
            Ok(ListToolsResult::with_all_items(vec![Tool::new(
                "greet",
                "asks for a name",
                json!({"type":"object"}).as_object().unwrap().clone(),
            )]))
        }
        async fn call_tool(
            &self,
            request: CallToolRequestParams,
            context: RequestContext<RoleServer>,
        ) -> std::result::Result<CallToolResponse, ErrorData> {
            let _ = request;
            let ask = rmcp::model::ElicitRequestParams::FormElicitationParams {
                meta: None,
                message: "What is your name?".into(),
                requested_schema: rmcp::model::ElicitationSchema::builder()
                    .required_string("name")
                    .build()
                    .unwrap(),
            };
            let answer = match context.peer.create_elicitation(ask).await {
                Ok(result) => json!({"action": result.action, "content": result.content}),
                Err(error) => json!({"action": "error", "error": error.to_string()}),
            };
            let _ = context
                .peer
                .notify_resource_updated(rmcp::model::ResourceUpdatedNotificationParam::new(
                    "file:///notes.md",
                ))
                .await;
            let accepted = answer["action"] == "accept";
            Ok(if accepted {
                CallToolResult::structured(json!({"hello": answer["content"]["name"]}))
            } else {
                CallToolResult::structured(json!({"declined": true}))
            }
            .into())
        }
    }

    async fn asker(options: McpClientOptions) -> McpConnection {
        let (server_io, client_io) = tokio::io::duplex(16384);
        tokio::spawn(async move {
            if let Ok(service) = Asker.serve(tokio::io::split(server_io)).await {
                let _ = service.waiting().await;
            }
        });
        let service = ClientSide::new("asker", options)
            .serve(tokio::io::split(client_io))
            .await
            .unwrap();
        McpConnection::finish(
            service,
            "asker".into(),
            "fixture".into(),
            vec!["greet".into()],
            Duration::from_secs(5),
        )
        .await
        .unwrap()
    }

    async fn greet(connection: &McpConnection) -> Value {
        let result = connection
            .service
            .call_tool(CallToolRequestParams::new("greet"))
            .await
            .unwrap();
        result.structured_content.unwrap()
    }

    #[tokio::test]
    async fn elicitation_reaches_the_host_and_resource_updates_are_reported() {
        let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = asked.clone();
        let handler: ElicitationHandler = Arc::new(move |request: ElicitationRequest| {
            seen.lock().unwrap().push(request.clone());
            Box::pin(async move {
                assert!(request.schema["properties"]["name"].is_object());
                ElicitationResponse::Accept(json!({"name": "Ada"}))
            })
        });
        let connection = asker(McpClientOptions::default().with_elicitation(handler)).await;
        let mut events = connection.resource_events();
        assert_eq!(greet(&connection).await, json!({"hello": "Ada"}));
        let request = asked.lock().unwrap()[0].clone();
        assert_eq!(request.server, "asker");
        assert_eq!(request.message, "What is your name?");
        let event = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            event,
            ResourceEvent::Updated {
                uri: "file:///notes.md".into()
            }
        );
        // Without a handler the client offers no elicitation, so the server cannot ask.
        let plain = asker(McpClientOptions::default()).await;
        let answer = greet(&plain).await;
        assert!(answer.get("hello").is_none(), "{answer}");
    }

    async fn setup(
        delay: Duration,
        timeout: Duration,
    ) -> (
        McpConnection,
        tokio::sync::oneshot::Sender<()>,
        Arc<AtomicUsize>,
    ) {
        let calls = Arc::new(AtomicUsize::new(0));
        let remote = Remote {
            calls: calls.clone(),
            delay,
        };
        let (server_io, client_io) = tokio::io::duplex(16384);
        let (stop, stopped) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            if let Ok(service) = remote.serve(tokio::io::split(server_io)).await {
                let token = service.cancellation_token();
                tokio::spawn(async move {
                    let _ = stopped.await;
                    token.cancel();
                });
                let _ = service.waiting().await;
            }
        });
        let service = ClientSide::new("fixture", McpClientOptions::default())
            .serve(tokio::io::split(client_io))
            .await
            .unwrap();
        let tools = service.list_all_tools().await.unwrap();
        let events = service.service().events.clone();
        (
            McpConnection {
                service: Arc::new(service),
                events,
                listens: Arc::default(),
                tools,
                allowed: ["echo".to_string()].into_iter().collect(),
                timeout,
                identity: "fixture".into(),
                namespace: "fixture".into(),
            },
            stop,
            calls,
        )
    }
    async fn wait(runtime: &Runtime, id: &crate::RunId, expected: RunStatus) -> crate::Run {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let run = runtime.get_run(id).await.unwrap();
                if run.status == expected {
                    return run;
                }
                assert!(
                    !matches!(
                        run.status,
                        RunStatus::Failed | RunStatus::Canceled | RunStatus::Tripwire
                    ),
                    "{run:?}"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }
    async fn start(connection: &McpConnection, db: &std::path::Path) -> (Runtime, crate::Run) {
        let mut registry = Registry::new();
        connection.register_tools(&mut registry, "1").unwrap();
        assert_eq!(
            registry.catalog().tools[0].description,
            "remote description"
        );
        registry
            .register_workflow(Workflow {
                id: "flow".into(),
                version: "1".into(),
                state: None,
                root: WorkflowNode::tool("step", "fixture__echo"),
            })
            .unwrap();
        let runtime = Runtime::open(db, registry).await.unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                "request",
                thread.id,
                Target::new(TargetKind::Workflow, "flow"),
                json!({}),
            ))
            .await
            .unwrap();
        (runtime, run)
    }
    #[tokio::test]
    async fn approval_precedes_remote_call_and_timeout_is_unknown() {
        let dir = tempfile::tempdir().unwrap();
        let (connection, server, calls) =
            setup(Duration::from_secs(2), Duration::from_millis(100)).await;
        let (runtime, run) = start(&connection, &dir.path().join("test.sqlite")).await;
        let pending = wait(&runtime, &run.id, RunStatus::Suspended).await;
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        runtime
            .approve_tool_call(&pending.id, &pending.pending_approvals[0].call_id)
            .await
            .unwrap();
        wait(&runtime, &run.id, RunStatus::OutcomeUnknown).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let events = runtime.events(&run.id, 0, 100).await.unwrap();
        assert!(events.events.iter().any(|e| e.event_type == "tool-call"));
        assert!(
            events
                .events
                .iter()
                .any(|e| e.event_type == "ruza-tool-outcome-unknown")
        );
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
        let _ = server.send(());
    }
    #[tokio::test]
    async fn disconnect_after_approval_is_unknown() {
        let dir = tempfile::tempdir().unwrap();
        let (connection, server, calls) =
            setup(Duration::from_secs(15), Duration::from_secs(10)).await;
        let (runtime, run) = start(&connection, &dir.path().join("test.sqlite")).await;
        let pending = wait(&runtime, &run.id, RunStatus::Suspended).await;
        runtime
            .approve_tool_call(&pending.id, &pending.pending_approvals[0].call_id)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while calls.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let _ = server.send(());
        tokio::time::timeout(
            Duration::from_secs(3),
            wait(&runtime, &run.id, RunStatus::OutcomeUnknown),
        )
        .await
        .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    }
    #[tokio::test]
    async fn cancellation_after_dispatch_is_unknown() {
        let dir = tempfile::tempdir().unwrap();
        let (connection, server, calls) =
            setup(Duration::from_secs(15), Duration::from_secs(10)).await;
        let (runtime, run) = start(&connection, &dir.path().join("test.sqlite")).await;
        let pending = wait(&runtime, &run.id, RunStatus::Suspended).await;
        runtime
            .approve_tool_call(&pending.id, &pending.pending_approvals[0].call_id)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while calls.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            runtime.cancel(&run.id).await.unwrap().status,
            RunStatus::OutcomeUnknown
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
        let _ = server.send(());
    }
    #[tokio::test]
    async fn streamable_http_roundtrip_uses_runtime_approval() {
        use rmcp::transport::streamable_http_server::{
            StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let remote = Remote {
            calls: calls.clone(),
            delay: Duration::ZERO,
        };
        let service: StreamableHttpService<Remote, LocalSessionManager> =
            StreamableHttpService::new(
                move || Ok(remote.clone()),
                Default::default(),
                StreamableHttpServerConfig::default(),
            );
        let router =
            axum::Router::new()
                .nest_service("/mcp", service)
                .layer(axum::middleware::from_fn(
                    |request: axum::extract::Request, next: axum::middleware::Next| async move {
                        if request
                            .headers()
                            .get("x-fixture-key")
                            .and_then(|v| v.to_str().ok())
                            != Some("private-fixture")
                        {
                            return axum::http::StatusCode::UNAUTHORIZED.into_response();
                        }
                        next.run(request).await
                    },
                ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let connection = McpConnection::connect_http(HttpConfig {
            namespace: "fixture".into(),
            url: format!("http://{addr}/mcp"),
            headers: [("x-fixture-key".into(), "private-fixture".into())]
                .into_iter()
                .collect(),
            allowed_tools: vec!["echo".into()],
            timeout: Duration::from_secs(3),
        })
        .await
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let (runtime, run) = start(&connection, &dir.path().join("http.sqlite")).await;
        let pending = wait(&runtime, &run.id, RunStatus::Suspended).await;
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        runtime
            .approve_tool_call(&pending.id, &pending.pending_approvals[0].call_id)
            .await
            .unwrap();
        let completed = wait(&runtime, &run.id, RunStatus::Success).await;
        assert_eq!(completed.output.unwrap()["structuredContent"]["ok"], true);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn protocol_tool_error_is_known_failure_not_outcome_unknown() {
        #[derive(Clone)]
        struct ErrorRemote;
        impl rmcp::ServerHandler for ErrorRemote {
            fn get_info(&self) -> ServerConfig {
                ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            }
            async fn list_tools(
                &self,
                _: Option<PaginatedRequestParams>,
                _: RequestContext<RoleServer>,
            ) -> std::result::Result<ListToolsResult, ErrorData> {
                Ok(ListToolsResult::with_all_items(vec![Tool::new(
                    "echo",
                    "remote description",
                    json!({"type":"object"}).as_object().unwrap().clone(),
                )]))
            }
            async fn call_tool(
                &self,
                _: CallToolRequestParams,
                _: RequestContext<RoleServer>,
            ) -> std::result::Result<CallToolResponse, ErrorData> {
                Ok(CallToolResult::error(vec![rmcp::model::ContentBlock::text(
                    "explicit domain failure",
                )])
                .into())
            }
        }
        let (server_io, client_io) = tokio::io::duplex(16384);
        let server_task = tokio::spawn(async move {
            if let Ok(service) = ErrorRemote.serve(tokio::io::split(server_io)).await {
                let _ = service.waiting().await;
            }
        });
        let service = ClientSide::new("fixture", McpClientOptions::default())
            .serve(tokio::io::split(client_io))
            .await
            .unwrap();
        let tools = service.list_all_tools().await.unwrap();
        let events = service.service().events.clone();
        let connection = McpConnection {
            service: Arc::new(service),
            events,
            listens: Arc::default(),
            tools,
            allowed: ["echo".to_string()].into_iter().collect(),
            timeout: Duration::from_secs(3),
            identity: "fixture".into(),
            namespace: "fixture".into(),
        };
        let dir = tempfile::tempdir().unwrap();
        let (runtime, run) = start(&connection, &dir.path().join("known.sqlite")).await;
        let pending = wait(&runtime, &run.id, RunStatus::Suspended).await;
        runtime
            .approve_tool_call(&pending.id, &pending.pending_approvals[0].call_id)
            .await
            .unwrap();
        let failed = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let current = runtime.get_run(&run.id).await.unwrap();
                if current.status == RunStatus::Failed {
                    return current;
                }
                assert_ne!(current.status, RunStatus::OutcomeUnknown, "{current:?}");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(
            failed
                .error
                .unwrap()
                .message
                .contains("explicit domain failure")
        );
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
        drop(connection);
        server_task.abort();
    }

    #[tokio::test]
    async fn server_exposes_non_interactive_agents_and_cancels_timed_out_runs() {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = Registry::new();
        registry
            .register_dynamic_tool(
                ToolDefinition {
                    id: "confirm".into(),
                    title: None,
                    request_context_schema: None,
                    description: "requires approval".into(),
                    version: "1".into(),
                    input_schema: json!({"type":"object"}),
                    output_schema: json!({}),
                    require_approval: true,
                    read_only: false,
                    strict: false,
                },
                |_, value| async move { Ok(value) },
            )
            .unwrap();
        registry
            .register_dynamic_tool(
                ToolDefinition {
                    id: "slow".into(),
                    title: None,
                    request_context_schema: None,
                    description: "slow tool".into(),
                    version: "1".into(),
                    input_schema: json!({"type":"object"}),
                    output_schema: json!({}),
                    require_approval: false,
                    read_only: false,
                    strict: false,
                },
                |context, value| async move {
                    tokio::select! {
                        _ = context.cancelled() => Err(Error::Internal("cancelled".into())),
                        _ = tokio::time::sleep(Duration::from_secs(10)) => Ok(value),
                    }
                },
            )
            .unwrap();
        registry
            .register_workflow(Workflow {
                id: "slow-flow".into(),
                version: "1".into(),
                state: None,
                root: WorkflowNode::tool("slow", "slow"),
            })
            .unwrap();
        registry
            .register_agent(crate::AgentDefinition::new(
                "helper",
                "1",
                crate::AgentModel::Scripted {
                    turns: vec![crate::ScriptedTurn::text("agent reply")],
                },
            ))
            .unwrap();
        registry
            .register_agent(
                crate::AgentDefinition::new(
                    "interactive",
                    "1",
                    crate::AgentModel::Scripted {
                        turns: vec![crate::ScriptedTurn::text("unused")],
                    },
                )
                .with_tools(["confirm"]),
            )
            .unwrap();
        let runtime = Runtime::open(dir.path().join("agents.sqlite"), registry)
            .await
            .unwrap();
        assert!(matches!(
            McpServer::with_agents_and_workflows(
                runtime.clone(),
                &[],
                &["interactive".into()],
                Duration::from_secs(2),
            ),
            Err(Error::Invalid(message)) if message.contains("user interaction")
        ));
        let server = McpServer::with_agents_and_workflows(
            runtime.clone(),
            &["slow-flow".into()],
            &["helper".into()],
            Duration::from_millis(80),
        )
        .unwrap();
        let (server_io, client_io) = tokio::io::duplex(16384);
        let server_task = tokio::spawn(async move {
            server
                .serve(tokio::io::split(server_io))
                .await
                .unwrap()
                .waiting()
                .await
                .unwrap()
        });
        let mut client = ().serve(tokio::io::split(client_io)).await.unwrap();
        let listed = client.list_all_tools().await.unwrap();
        assert_eq!(listed.len(), 2);
        let helper_tool = listed.iter().find(|tool| tool.name == "helper").unwrap();
        assert_eq!(
            Value::Object((*helper_tool.input_schema).clone()),
            json!({"type":"object","properties":{"prompt":{"type":"string"}},"required":["prompt"]})
        );
        let reply = client
            .call_tool(
                CallToolRequestParams::new("helper")
                    .with_arguments(json!({"prompt":"hello"}).as_object().unwrap().clone()),
            )
            .await
            .unwrap();
        // The handshake versions of the protocol allow only objects as structured content, so a plain
        // string reaches the client as text.
        assert_eq!(reply.is_error, Some(false));
        assert_eq!(reply.content[0].as_text().unwrap().text, r#""agent reply""#);
        assert_eq!(reply.structured_content, None);
        let timed_out = client
            .call_tool(
                CallToolRequestParams::new("slow-flow")
                    .with_arguments(json!({}).as_object().unwrap().clone()),
            )
            .await
            .unwrap();
        assert_eq!(timed_out.is_error, Some(true));
        let run_id = crate::RunId::from(
            timed_out.structured_content.as_ref().unwrap()["run_id"]
                .as_str()
                .unwrap()
                .to_owned(),
        );
        let cancelled = runtime.get_run(&run_id).await.unwrap();
        assert!(matches!(
            cancelled.status,
            RunStatus::Canceled | RunStatus::OutcomeUnknown
        ));
        client.close().await.unwrap();
        let _ = server_task.await;
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    }
}
