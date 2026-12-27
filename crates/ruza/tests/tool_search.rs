//! With tool search, requests advertise only the always-on tools and `search_tools`; tools a
//! search returns become callable from the next step.

use axum::{Json, Router, extract::State, routing::post};
use ruza::{
    AgentDefinition, AgentModel, LanguageModel, Registry, RunStatus, Runtime, StartRun, Target,
    TargetKind, ToolSearch,
};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

fn sse(events: Vec<Value>) -> String {
    events
        .into_iter()
        .map(|event| format!("data: {event}\n\n"))
        .collect()
}

fn call(id: &str, name: &str, args: Value) -> String {
    sse(vec![
        json!({"type":"message_start","message":{"id":id,"type":"message","role":"assistant","model":"fixture","content":[],"usage":{"input_tokens":5,"output_tokens":0}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":id,"name":name,"input":{}}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":args.to_string()}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":1}}),
        json!({"type":"message_stop"}),
    ])
}

fn text(body: &str) -> String {
    sse(vec![
        json!({"type":"message_start","message":{"id":"done","type":"message","role":"assistant","model":"fixture","content":[],"usage":{"input_tokens":5,"output_tokens":0}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":body}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":1}}),
        json!({"type":"message_stop"}),
    ])
}

fn advertised(request: &Value) -> Vec<String> {
    let mut names: Vec<String> = request["tools"]
        .as_array()
        .map(|tools| {
            tools
                .iter()
                .filter_map(|tool| tool["name"].as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    names
}

#[tokio::test]
async fn searched_tools_become_callable_from_the_next_step() {
    async fn respond(
        State(requests): State<Arc<Mutex<Vec<Value>>>>,
        Json(body): Json<Value>,
    ) -> impl axum::response::IntoResponse {
        let mut requests = requests.lock().unwrap();
        let index = requests.len();
        requests.push(body);
        let reply = match index {
            0 => call("s1", "search_tools", json!({"query": "send email"})),
            1 => call("e1", "send_email", json!({"to": "ada@example.com"})),
            _ => text("sent"),
        };
        ([("content-type", "text/event-stream")], reply)
    }
    let requests = Arc::new(Mutex::new(Vec::new()));
    let router = Router::new()
        .route("/v1/messages", post(respond))
        .with_state(requests.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

    let mut registry = Registry::new();
    let sent = Arc::new(Mutex::new(0));
    for (name, description) in [
        ("send_email", "Send an email message to a recipient."),
        ("create_event", "Create a calendar event."),
        ("convert_currency", "Convert an amount between currencies."),
        ("get_time", "Current time in a time zone."),
    ] {
        let sent = sent.clone();
        registry
            .register_tool::<Value, Value, _>(name, "1", false, move |_, input| {
                if name == "send_email" {
                    *sent.lock().unwrap() += 1;
                }
                Ok(json!({"ok": true, "input": input}))
            })
            .unwrap();
        registry.describe_tool(name, "1", description).unwrap();
    }
    let model = rig_core::providers::anthropic::AnthropicConfig::new("fixture-key")
        .with_base_url(&base)
        .client()
        .completion("fixture");
    registry
        .register_agent(
            AgentDefinition::new(
                "assistant",
                "1",
                AgentModel::instance("search-fixture", LanguageModel::from_rig(model)),
            )
            .with_tools(["send_email", "create_event", "convert_currency", "get_time"])
            .with_max_steps(5)
            .with_tool_search(ToolSearch::new(["get_time"])),
        )
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "search",
            thread.id,
            Target::new(TargetKind::Agent, "assistant"),
            json!("email ada"),
        ))
        .await
        .unwrap();
    let done = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let run = runtime.get_run(&run.id).await.unwrap();
            if !matches!(run.status, RunStatus::Waiting | RunStatus::Running) {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(done.status, RunStatus::Success, "{done:?}");
    assert_eq!(*sent.lock().unwrap(), 1);
    let requests = requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 3);
    // First step: only the always-on tool and the search tool.
    assert_eq!(advertised(&requests[0]), ["get_time", "search_tools"]);
    // After searching for email, send_email is advertised; unrelated tools still are not.
    assert_eq!(
        advertised(&requests[1]),
        ["get_time", "search_tools", "send_email"]
    );
    server.abort();
}
