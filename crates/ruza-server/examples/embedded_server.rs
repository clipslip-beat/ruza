//! Serve your own agents over the `/v1` HTTP and WebSocket API and drive them with the typed
//! client, offline: `cargo run --locked -p ruza-server --example embedded_server`.

use ruza::{AgentDefinition, AgentModel, Registry, Runtime, ScriptedTurn};
use ruza_client::{ApiClient, ConnectionConfig, StartRequest, Target};
use ruza_server::{ServerConfig, serve_with_shutdown};
use serde_json::{Value, json};
use std::sync::Arc;

const TERMINAL: [&str; 5] = [
    "success",
    "failed",
    "canceled",
    "tripwire",
    "outcome_unknown",
];

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Application code: one approval-gated tool and an agent that uses it.
    let mut registry = Registry::new();
    registry.register_tool::<Value, Value, _>("send_invoice", "1", true, |_, input| {
        Ok(json!({ "sent": input }))
    })?;
    registry.register_agent(
        AgentDefinition::new(
            "billing",
            "1",
            AgentModel::Scripted {
                turns: vec![
                    ScriptedTurn::tool_call(
                        "invoice",
                        "send_invoice",
                        json!({"customer": "acme", "amount": 42}),
                    ),
                    ScriptedTurn::text("Invoice sent to acme."),
                ],
            },
        )
        .with_instructions("Send invoices when asked.")
        .with_tools(["send_invoice"]),
    )?;

    let directory = tempfile::tempdir()?;
    let runtime = Arc::new(Runtime::open(directory.path().join("server.sqlite"), registry).await?);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    // Every request and WebSocket must carry this bearer token.
    let token = uuid::Uuid::new_v4().simple().to_string();
    let config = ServerConfig {
        token: Some(token.clone()),
        ..ServerConfig::default()
    };
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(serve_with_shutdown(
        listener,
        runtime.clone(),
        config,
        async {
            let _ = stopped.await;
        },
    ));

    let client = ApiClient::new(ConnectionConfig {
        base_url: format!("http://{address}"),
        token,
    })?;
    let thread = client.create_thread("billing").await?;
    let run = client
        .start(StartRequest {
            // Keep the request ID: retrying with it returns the same run instead of a second one.
            request_id: "invoice-acme-1".into(),
            thread_id: thread.id,
            target: Target {
                kind: "agent".into(),
                id: "billing".into(),
                version: None,
            },
            input: json!("Invoice acme for 42"),
            retrieval_refs: Vec::new(),
            context_window: None,
            request_context: None,
        })
        .await?;

    // Events are durable. After a disconnect, reconnect with `socket(run_id, cursor)` to receive
    // only what you missed; reconnecting never re-runs a model turn or a tool.
    let mut events = client.socket(&run.id, 0).await?;
    while let Some(event) = events.next_event().await? {
        println!("#{} {}", event.seq, event.event_type);
        if event.event_type == "tool-call-approval" {
            // Approvals bind to the stored arguments and tool version shown here.
            for approval in client.run(&run.id).await?.pending_approvals {
                println!("  approving {} {}", approval.tool_id, approval.input);
                client.approve(&run.id, &approval.call_id).await?;
            }
        }
        let status = event.payload["status"].as_str().unwrap_or_default();
        if event.event_type == "ruza-run-status" && TERMINAL.contains(&status) {
            break;
        }
    }
    let finished = client.run(&run.id).await?;
    println!("{}: {}", finished.status, finished.output);

    let _ = stop.send(());
    server.await??;
    runtime.shutdown(std::time::Duration::from_secs(5)).await?;
    Ok(())
}
