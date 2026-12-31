use ruza::{AgentDefinition, AgentModel, Registry, Runtime, Workflow, WorkflowNode};
use ruza_server::{ServerConfig, serve};
use schemars::JsonSchema;
use serde::Deserialize;
use std::sync::Arc;

#[derive(Deserialize, JsonSchema)]
struct Greeting {
    name: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut registry = Registry::new();
    registry.register_tool::<Greeting, String, _>("greet", "1", false, |_, input| {
        Ok(format!("Hello, {}!", input.name))
    })?;
    registry.register_workflow(Workflow::new(
        "greet",
        "1",
        WorkflowNode::tool("greet", "greet"),
    ))?;
    // Set RUZA_MODEL, for example to `openai/gpt-5`, and the provider's API key to add an agent.
    // Then talk to it with `ruza --server http://127.0.0.1:4111`.
    // A stored version never changes, so naming it after the model lets you switch models.
    if let Ok(model) = std::env::var("RUZA_MODEL") {
        registry.register_agent(
            AgentDefinition::new("assistant", model.clone(), AgentModel::router(model))
                .with_instructions("You greet people. Use the greet tool for every greeting.")
                .with_tools(["greet"]),
        )?;
    }
    let database = std::env::var("RUZA_DATABASE").unwrap_or_else(|_| "ruza.db".into());
    let runtime = Arc::new(Runtime::open(database, registry).await?);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:4111").await?;
    println!("Listening on http://{}", listener.local_addr()?);
    serve(listener, runtime, ServerConfig::default()).await?;
    Ok(())
}
