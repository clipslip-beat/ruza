//! Local HTTP/SSE fixture with generated source and captured model requests.
use axum::{Json, Router, extract::State, routing::post};
use ruza::{AgentModel, LanguageModel};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

pub fn response(code: Option<&str>) -> String {
    let mut events = vec![
        json!({"type":"message_start","message":{"id":"fixture","type":"message","role":"assistant","model":"fixture","content":[],"usage":{"input_tokens":1,"output_tokens":0}}}),
    ];
    if let Some(code) = code {
        events.extend([
            json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"generated-program","name":"execute_js","input":{}}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":json!({"code":code}).to_string()}}),
            json!({"type":"content_block_stop","index":0}),
        ]);
    } else {
        events.extend([
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"summary received"}}),
            json!({"type":"content_block_stop","index":0}),
        ]);
    }
    events.extend([
        json!({"type":"message_delta","delta":{"stop_reason":if code.is_some(){"tool_use"}else{"end_turn"}},"usage":{"output_tokens":1}}),
        json!({"type":"message_stop"}),
    ]);
    events
        .into_iter()
        .map(|event| format!("data: {event}\n\n"))
        .collect()
}

#[derive(Clone)]
struct StateData {
    code: String,
    requests: Arc<Mutex<Vec<Value>>>,
}

pub struct Fixture {
    pub base: String,
    pub requests: Arc<Mutex<Vec<Value>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Fixture {
    pub async fn start(code: &str) -> Self {
        async fn respond(
            State(state): State<StateData>,
            Json(body): Json<Value>,
        ) -> impl axum::response::IntoResponse {
            let mut requests = state.requests.lock().unwrap();
            let first = requests.is_empty();
            requests.push(body);
            (
                [("content-type", "text/event-stream")],
                response(first.then_some(state.code.as_str())),
            )
        }
        let requests = Arc::new(Mutex::new(Vec::new()));
        let router = Router::new()
            .route("/v1/messages", post(respond))
            .with_state(StateData {
                code: code.into(),
                requests: requests.clone(),
            });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        Self {
            base,
            requests,
            task,
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub fn model(base: &str) -> AgentModel {
    let model = rig_core::providers::anthropic::AnthropicConfig::new("fixture-key")
        .with_base_url(base)
        .client()
        .completion("fixture");
    AgentModel::instance("code-mode-fixture", LanguageModel::from_rig(model))
}
