//! Local stdio test server launched by the MCP integration tests.
use ruza::{Registry, Runtime, Workflow, WorkflowNode, mcp::McpServer};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Deserialize, JsonSchema)]
struct Input {
    value: String,
}
#[derive(Serialize, JsonSchema)]
struct Output {
    value: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args().nth(1).ok_or("missing database path")?;
    let mut registry = Registry::new();
    registry.register_tool::<Input, Output, _>("echo", "1", false, |_, input| {
        Ok(Output { value: input.value })
    })?;
    registry.register_workflow(Workflow {
        id: "echo".into(),
        version: "1".into(),
        state: None,
        root: WorkflowNode::tool("echo", "echo"),
    })?;
    let runtime = Runtime::open(path, registry).await?;
    McpServer::new(runtime, &["echo".into()], Duration::from_secs(5))?
        .serve_stdio()
        .await?;
    Ok(())
}
