//! A server that only speaks MCP 2026-07-28, which has no `initialize` handshake.
#![cfg(feature = "mcp")]
use rmcp::{
    ServiceExt,
    model::*,
    service::{RequestContext, RoleServer, SubscriptionContext},
    transport::streamable_http_server::{
        StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
    },
};
use ruza::{
    Registry, RunStatus, Runtime, StartRun, Target, TargetKind, Workflow, WorkflowNode,
    mcp::{
        ElicitationRequest, ElicitationResponse, HttpConfig, McpClientOptions, McpConnection,
        McpReadPolicy, ResourceEvent, StdioConfig,
    },
};
use serde_json::json;
use std::{borrow::Cow, sync::Arc, time::Duration};
use tokio::sync::{Notify, broadcast::Receiver};

const NOTES: &str = "file:///notes.md";
const PRIVATE: &str = "file:///private.md";

#[derive(Clone, Default)]
struct Modern {
    changed: Arc<Notify>,
    /// Ends the open subscription, as a server does before it restarts.
    end: Arc<Notify>,
}

impl rmcp::ServerHandler for Modern {
    fn supported_protocol_versions(&self) -> Cow<'static, [ProtocolVersion]> {
        Cow::Borrowed(&[ProtocolVersion::V_2026_07_28])
    }

    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(
            ServerCapabilities::builder()
                .enable_tools()
                .enable_resources()
                .enable_resources_subscribe()
                .build(),
        )
    }

    async fn list_tools(
        &self,
        _: Option<PaginatedRequestParams>,
        _: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let schema = json!({"type":"object"}).as_object().unwrap().clone();
        let greet = Tool::new("greet", "asks for a name", schema);
        Ok(ListToolsResult::with_all_items(vec![greet]))
    }

    /// Asks in its first reply; the client calls again with the answer.
    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let Some(answers) = request.input_responses else {
            let ask = ElicitRequestParams::FormElicitationParams {
                meta: None,
                message: "What is your name?".into(),
                requested_schema: ElicitationSchema::builder()
                    .required_string("name")
                    .build()
                    .unwrap(),
            };
            let mut requests = InputRequests::new();
            requests.insert(
                "name".into(),
                InputRequest::Elicitation(ElicitRequest::new(ask)),
            );
            return Ok(InputRequiredResult::new(Some(requests), None).into());
        };
        let name = &answers["name"]["content"]["name"];
        Ok(CallToolResult::structured(json!({"hello": name})).into())
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        _: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, ErrorData> {
        let contents = ResourceContents::text("remember the milk", request.uri);
        Ok(ReadResourceResult::new(vec![contents]).into())
    }

    fn accepted_subscription_filter(
        &self,
        requested: &SubscriptionFilter,
    ) -> Option<SubscriptionFilter> {
        let mut accepted = requested.supported_by(&self.get_info().capabilities);
        if let Some(uris) = &mut accepted.resource_subscriptions {
            uris.retain(|uri| uri != PRIVATE);
        }
        Some(accepted)
    }

    async fn listen(&self, context: SubscriptionContext) -> Result<(), ErrorData> {
        loop {
            tokio::select! {
                _ = context.cancelled() => return Ok(()),
                _ = self.end.notified() => return Ok(()),
                _ = self.changed.notified() => {
                    let _ = context.sink().notify_resource_updated(NOTES).await;
                }
            }
        }
    }
}

impl Modern {
    async fn connect(&self, options: McpClientOptions) -> McpConnection {
        let handler = self.clone();
        let service: StreamableHttpService<Modern, LocalSessionManager> =
            StreamableHttpService::new(
                move || Ok(handler.clone()),
                Default::default(),
                StreamableHttpServerConfig::default(),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let router = axum::Router::new().nest_service("/mcp", service);
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let config = HttpConfig {
            namespace: "modern".into(),
            url: format!("http://{address}/mcp"),
            headers: Default::default(),
            allowed_tools: vec!["greet".into()],
            timeout: Duration::from_secs(5),
        };
        McpConnection::connect_http_with(config, options)
            .await
            .unwrap()
    }
}

async fn next(events: &mut Receiver<ResourceEvent>) -> ResourceEvent {
    tokio::time::timeout(Duration::from_secs(10), events.recv())
        .await
        .expect("an event arrives")
        .unwrap()
}

#[tokio::test]
async fn tools_and_their_questions_work() {
    let options =
        McpClientOptions::default().with_elicitation(Arc::new(|request: ElicitationRequest| {
            Box::pin(async move {
                assert_eq!(request.message, "What is your name?");
                ElicitationResponse::Accept(json!({"name": "Ada"}))
            })
        }));
    let connection = Modern::default().connect(options).await;
    let mut registry = Registry::new();
    connection
        .register_tools_with_approval(&mut registry, "1", false)
        .unwrap();
    let greet = WorkflowNode::tool("greet", connection.tool_ids()[0].clone());
    registry
        .register_workflow(Workflow::new("greeting", "1", greet))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap().id;
    let workflow = Target::new(TargetKind::Workflow, "greeting");
    let run = runtime
        .start(StartRun::new("greet", thread, workflow, json!({})))
        .await
        .unwrap();
    let run = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let run = runtime.get_run(&run.id).await.unwrap();
            if !matches!(run.status, RunStatus::Waiting | RunStatus::Running) {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(run.status, RunStatus::Success, "{run:?}");
    let output = run.output.unwrap().to_string();
    assert!(output.contains(r#""hello":"Ada""#), "{output}");
}

/// Not a test: the process that [`a_stdio_server_is_started_again_without_the_handshake`] starts.
#[tokio::test]
#[ignore]
async fn stdio_server() {
    let service = Modern::default().serve(rmcp::transport::stdio()).await;
    // A server is free to exit after a request that it does not understand.
    if let Ok(service) = service {
        let _ = service.waiting().await;
    }
}

#[tokio::test]
async fn a_stdio_server_is_started_again_without_the_handshake() {
    let command = std::env::current_exe().unwrap();
    let args = ["--exact", "stdio_server", "--ignored", "--nocapture"];
    let connection = McpConnection::connect(StdioConfig {
        namespace: "modern".into(),
        command: command.to_str().unwrap().into(),
        args: args.map(String::from).into(),
        allowed_tools: vec!["*".into()],
        timeout: Duration::from_secs(10),
    })
    .await
    .unwrap();
    assert_eq!(connection.tool_ids(), ["modern__greet"]);
}

#[tokio::test]
async fn a_subscription_reports_changes_until_it_is_ended() {
    let server = Modern::default();
    let connection = server.connect(McpClientOptions::default()).await;
    let policy = McpReadPolicy {
        allowed_resources: vec![NOTES.into()],
        ..Default::default()
    };
    let notes = connection.read_resource(NOTES, &policy).await.unwrap();
    assert!(serde_json::to_string(&notes).unwrap().contains("milk"));

    let updated = ResourceEvent::Updated { uri: NOTES.into() };
    let mut events = connection.resource_events();
    connection.subscribe_resource(NOTES).await.unwrap();
    server.changed.notify_one();
    assert_eq!(next(&mut events).await, updated);

    // The server ends the stream; the client opens another one and says that it may have missed
    // a change.
    server.end.notify_one();
    assert_eq!(next(&mut events).await, updated);
    server.changed.notify_one();
    assert_eq!(next(&mut events).await, updated);

    connection.unsubscribe_resource(NOTES).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    server.changed.notify_one();
    let quiet = tokio::time::timeout(Duration::from_millis(300), events.recv()).await;
    assert!(quiet.is_err(), "{quiet:?}");
    assert!(connection.subscribe_resource(PRIVATE).await.is_err());
}
