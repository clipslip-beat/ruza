#![cfg(feature = "mcp")]
use rmcp::{
    ServiceExt,
    model::{CallToolRequestParams, ProtocolVersion},
    service::{ClientLifecycleMode, ClientServiceExt},
    transport::{
        StreamableHttpClientTransport, streamable_http_client::StreamableHttpClientTransportConfig,
    },
};
use ruza::{Registry, Runtime, ToolDefinition, Workflow, WorkflowNode, mcp::McpServer};
use serde_json::json;
use std::{net::SocketAddr, time::Duration};

#[tokio::test]
async fn sdk_http_service_handshake_workflow_and_origin_guard() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_dynamic_tool(
            ToolDefinition {
                id: "echo".into(),
                title: None,
                request_context_schema: None,
                description: "echo".into(),
                version: "1".into(),
                input_schema: json!({"type":"object"}),
                output_schema: json!({}),
                require_approval: false,
                read_only: false,
                strict: false,
            },
            |_, value| async { Ok(value) },
        )
        .unwrap();
    registry
        .register_workflow(Workflow {
            id: "echo".into(),
            version: "1".into(),
            state: None,
            root: WorkflowNode::tool("echo", "echo"),
        })
        .unwrap();
    let runtime = Runtime::open(dir.path().join("mcp.sqlite"), registry)
        .await
        .unwrap();
    let service = McpServer::new(runtime.clone(), &["echo".into()], Duration::from_secs(5))
        .unwrap()
        .into_http_service();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, axum::Router::new().nest_service("/mcp", service))
            .await
            .unwrap()
    });
    let url = format!("http://{addr}/mcp");
    let blocked = reqwest::Client::new()
        .post(&url)
        .header("Origin", "https://attacker.example")
        .header("Accept", "application/json, text/event-stream")
        .json(&json!({"jsonrpc":"2.0", "id":1,"method":"initialize","params":{}}))
        .send()
        .await
        .unwrap();
    assert_eq!(blocked.status(), reqwest::StatusCode::FORBIDDEN);
    let modern = ClientLifecycleMode::Discover {
        preferred_versions: vec![ProtocolVersion::V_2026_07_28],
    };
    for lifecycle in [ClientLifecycleMode::Initialize, modern] {
        let transport = StreamableHttpClientTransport::with_client(
            reqwest::Client::new(),
            StreamableHttpClientTransportConfig::with_uri(url.clone()),
        );
        let mut client = ().serve_with_lifecycle(transport, lifecycle).await.unwrap();
        assert_eq!(client.list_all_tools().await.unwrap().len(), 1);
        assert!(
            client
                .call_tool(CallToolRequestParams::new("denied"))
                .await
                .is_err()
        );
        let arguments = json!({"text":"real HTTP"}).as_object().unwrap().clone();
        let result = client
            .call_tool(CallToolRequestParams::new("echo").with_arguments(arguments))
            .await
            .unwrap();
        assert_eq!(result.structured_content.unwrap()["text"], "real HTTP");
        client.close().await.unwrap();
    }
    server.abort();
    let _ = server.await;
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

// The parent test invokes the child entry point in a separate process so tests never launch Cargo.
#[tokio::test]
#[ignore]
async fn http_server_child() {
    let Some(directory) = std::env::var_os("RUZA_MCP_HTTP_CHILD_DIR") else {
        return;
    };
    let directory = std::path::PathBuf::from(directory);
    let mut registry = Registry::new();
    registry
        .register_dynamic_tool(
            ToolDefinition {
                id: "echo".into(),
                title: None,
                request_context_schema: None,
                description: "subprocess echo".into(),
                version: "1".into(),
                input_schema: json!({"type":"object"}),
                output_schema: json!({}),
                require_approval: false,
                read_only: false,
                strict: false,
            },
            |_, input| async { Ok(input) },
        )
        .unwrap();
    registry
        .register_workflow(Workflow {
            id: "echo".into(),
            version: "1".into(),
            state: None,
            root: WorkflowNode::tool("echo", "echo"),
        })
        .unwrap();
    let runtime = Runtime::open(directory.join("child.sqlite"), registry)
        .await
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let service = McpServer::new(runtime, &["echo".into()], Duration::from_secs(5))
        .unwrap()
        .into_http_service();
    std::fs::write(directory.join("address"), address.to_string()).unwrap();
    axum::serve(listener, axum::Router::new().nest_service("/mcp", service))
        .await
        .unwrap();
}

#[tokio::test]
async fn real_process_streamable_http_handshake_and_workflow() {
    let dir = tempfile::tempdir().unwrap();
    let mut process = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "http_server_child"])
        .env("RUZA_MCP_HTTP_CHILD_DIR", dir.path())
        .kill_on_drop(true)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let address = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            // The file exists, still empty, for a moment before the child has written the address.
            let address = tokio::fs::read_to_string(dir.path().join("address")).await;
            if let Some(address) = address
                .ok()
                .and_then(|text| text.parse::<SocketAddr>().ok())
            {
                break address;
            }
            assert!(
                process.try_wait().unwrap().is_none(),
                "MCP subprocess failed to start"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let transport = StreamableHttpClientTransport::with_client(
        reqwest::Client::new(),
        StreamableHttpClientTransportConfig::with_uri(format!("http://{address}/mcp")),
    );
    let mut client = ().serve(transport).await.unwrap();
    let result = client
        .call_tool(
            CallToolRequestParams::new("echo")
                .with_arguments(json!({"child":true}).as_object().unwrap().clone()),
        )
        .await
        .unwrap();
    assert_eq!(result.structured_content.unwrap()["child"], true);
    client.close().await.unwrap();
    process.kill().await.unwrap();
    process.wait().await.unwrap();
}
