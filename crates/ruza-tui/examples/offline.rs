//! Try the interface without a model provider: `cargo run -p ruza-tui --example offline`.
//!
//! A scripted model works on a temporary project with the real built-in tools, so approvals,
//! diffs, streaming and session resume behave exactly as with a real model.

use ruza::{AgentDefinition, AgentModel, Registry, Runtime, ScriptedTurn};
use ruza_client::{ApiClient, ConnectionConfig};
use ruza_tools::{ApprovalPolicy, Workspace};
use serde_json::json;
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let project = tempfile::tempdir()?;
    std::fs::create_dir(project.path().join("src"))?;
    std::fs::write(
        project.path().join("src/main.rs"),
        "fn main() {\n    println!(\"Hello, world!\");\n}\n",
    )?;
    let workspace = Workspace::new(project.path())?;
    let mut registry = Registry::new();
    let tools = ruza_tools::register(&mut registry, &workspace, ApprovalPolicy::OnRequest)?;
    let model = AgentModel::Scripted {
        turns: vec![
            ScriptedTurn::tool_call("c1", "find_files", json!({"pattern": "**/*.rs"})),
            ScriptedTurn::tool_call("c2", "read_file", json!({"path": "src/main.rs"})),
            ScriptedTurn::tool_call(
                "c3",
                "edit_file",
                json!({"path": "src/main.rs", "old_string": "Hello, world!", "new_string": "Hello from Ruza!"}),
            ),
            ScriptedTurn::tool_call(
                "c4",
                "shell",
                json!({"command": "for step in 1 2 3; do echo checking $step; sleep 0.6; done; grep -n Ruza src/main.rs"}),
            ),
            ScriptedTurn::text(
                "Updated the greeting in `src/main.rs`.\n\n- **Changed:** the `println!` text\n- **Checked:** `grep` finds the new line\n\n```rust\nprintln!(\"Hello from Ruza!\");\n```",
            ),
        ],
    };
    registry.register_agent(
        AgentDefinition::new("ruza", "offline", model)
            .with_instructions(ruza_tools::coding_instructions(&workspace))
            .with_tools(tools)
            .with_max_steps(10),
    )?;
    let data = tempfile::tempdir()?;
    let runtime = Arc::new(Runtime::open(data.path().join("ruza.db"), registry).await?);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base_url = format!("http://{}", listener.local_addr()?);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(ruza_server::serve_with_shutdown(
        listener,
        runtime.clone(),
        ruza_server::ServerConfig::default(),
        async move {
            let _ = stopped.await;
        },
    ));
    let client = ApiClient::new(ConnectionConfig {
        base_url,
        token: String::new(),
    })?;
    let options = ruza_tui::Options {
        label: "offline sample model".into(),
        workspace: Some(workspace.root().display().to_string()),
        agent: Some("ruza".into()),
        ..Default::default()
    };
    ruza_tui::run(client, options).await?;
    let _ = stop.send(());
    server.await??;
    runtime.shutdown(std::time::Duration::from_secs(5)).await?;
    Ok(())
}
