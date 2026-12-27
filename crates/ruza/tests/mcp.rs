#![cfg(feature = "mcp")]

use rmcp::{ServiceExt, model::CallToolRequestParams};
use ruza::{
    Registry, Runtime, Workflow, WorkflowNode,
    mcp::{McpConnection, McpServer, StdioConfig},
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::time::Duration;

#[derive(Deserialize, JsonSchema)]
struct Input {
    value: String,
}
#[derive(Serialize, JsonSchema)]
struct Output {
    value: String,
}

#[tokio::test]
async fn inprocess_protocol_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_tool::<Input, Output, _>("echo", "1", false, |_, input| {
            Ok(Output { value: input.value })
        })
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "echo".into(),
            version: "1".into(),
            root: WorkflowNode::tool("echo", "echo"),
        })
        .unwrap();
    let runtime = Runtime::open(dir.path().join("test.sqlite"), registry)
        .await
        .unwrap();
    let server = McpServer::new(runtime.clone(), &["echo".into()], Duration::from_secs(5)).unwrap();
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
    assert_eq!(client.list_all_tools().await.unwrap().len(), 1);
    let result = client
        .call_tool(
            CallToolRequestParams::new("echo")
                .with_arguments(json!({"value":"中文"}).as_object().unwrap().clone()),
        )
        .await
        .unwrap();
    assert_eq!(result.structured_content.unwrap()["value"], "中文");
    client.close().await.unwrap();
    server_task.await.unwrap();
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn empty_command_is_rejected_before_spawn() {
    let error = McpConnection::connect(StdioConfig {
        namespace: "fixture".into(),
        command: String::new(),
        args: vec![],
        allowed_tools: vec![],
        timeout: Duration::from_secs(1),
    })
    .await;
    assert!(matches!(error, Err(ruza::Error::Invalid(_))));
}

#[tokio::test]
async fn server_rejects_workflow_with_wait_or_approval() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_tool::<Input, Output, _>("echo", "1", false, |_, input| {
            Ok(Output { value: input.value })
        })
        .unwrap();
    registry
        .register_tool::<Input, Output, _>("approved", "1", true, |_, input| {
            Ok(Output { value: input.value })
        })
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "wait".into(),
            version: "1".into(),
            root: WorkflowNode::Sequence {
                id: "sequence".into(),
                steps: vec![
                    WorkflowNode::tool("echo", "echo"),
                    WorkflowNode::wait_input::<Input>("wait", "please enter input"),
                ],
            },
        })
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "approval".into(),
            version: "1".into(),
            root: WorkflowNode::tool("approved", "approved"),
        })
        .unwrap();
    let runtime = Runtime::open(dir.path().join("test.sqlite"), registry)
        .await
        .unwrap();
    for id in ["wait", "approval"] {
        assert!(
            matches!(McpServer::new(runtime.clone(), &[id.into()], Duration::from_secs(5)), Err(ruza::Error::Invalid(message)) if message.contains("user interaction"))
        );
    }
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}
