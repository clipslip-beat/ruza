//! Local HTTP/SSE model fixture; it only verifies protocol and recovery and does not represent a real vendor.
use axum::{Json, Router, extract::State, routing::post};
use ruza::{AgentModel, LanguageModel};
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

pub const REJECTED_TEXT: &str = "private-rejected-candidate";
pub const REJECTED_ARGUMENT: &str = "private-rejected-tool-argument";
pub const REJECTED_REASONING: &str = "private-rejected-reasoning";
pub const FEEDBACK: &str = "trusted-feedback-once";

pub fn sse(text: &str, tool: Option<(&str, Value)>, reasoning: bool) -> String {
    let mut events = vec![
        json!({"type":"message_start","message":{"id":"fixture-message","type":"message","role":"assistant","model":"fixture","content":[],"usage":{"input_tokens":7,"output_tokens":0}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":text}}),
        json!({"type":"content_block_stop","index":0}),
    ];
    if let Some((id, arguments)) = &tool {
        events.extend([
            json!({"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":id,"name":"effect","input":{}}}),
            json!({"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":arguments.to_string()}}),
            json!({"type":"content_block_stop","index":1}),
        ]);
    }
    if reasoning {
        events.extend([
            json!({"type":"content_block_start","index":2,"content_block":{"type":"thinking","thinking":"","signature":""}}),
            json!({"type":"content_block_delta","index":2,"delta":{"type":"thinking_delta","thinking":REJECTED_REASONING}}),
            json!({"type":"content_block_delta","index":2,"delta":{"type":"signature_delta","signature":"private-rejected-signature"}}),
            json!({"type":"content_block_stop","index":2}),
        ]);
    }
    events.extend([
        json!({"type":"message_delta","delta":{"stop_reason":if tool.is_some(){"tool_use"}else{"end_turn"}},"usage":{"output_tokens":11}}),
        json!({"type":"message_stop"}),
    ]);
    events
        .into_iter()
        .map(|event| format!("data: {event}\n\n"))
        .collect()
}

#[derive(Clone)]
struct FixtureState {
    requests: Arc<Mutex<Vec<Value>>>,
    responses: Arc<Mutex<VecDeque<String>>>,
}

pub struct ModelFixture {
    pub base: String,
    pub requests: Arc<Mutex<Vec<Value>>>,
    task: tokio::task::JoinHandle<()>,
}

impl ModelFixture {
    pub async fn start(responses: Vec<String>) -> Self {
        async fn respond(
            State(state): State<FixtureState>,
            Json(body): Json<Value>,
        ) -> impl axum::response::IntoResponse {
            state.requests.lock().unwrap().push(body);
            let response = state
                .responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("model requests exceeded fixture budget");
            ([("content-type", "text/event-stream")], response)
        }
        let requests = Arc::new(Mutex::new(Vec::new()));
        let state = FixtureState {
            requests: requests.clone(),
            responses: Arc::new(Mutex::new(responses.into())),
        };
        let router = Router::new()
            .route("/v1/messages", post(respond))
            .with_state(state);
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

impl Drop for ModelFixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub fn model(base: &str) -> AgentModel {
    let model = rig_core::providers::anthropic::AnthropicConfig::new("fixture-not-a-secret")
        .with_base_url(base)
        .client()
        .completion("fixture");
    AgentModel::instance(
        "anthropic/guardrail-fixture",
        LanguageModel::from_rig(model),
    )
}

pub fn assert_no_rejected(value: &impl serde::Serialize) {
    let text = serde_json::to_string(value).unwrap();
    for marker in [
        REJECTED_TEXT,
        REJECTED_ARGUMENT,
        REJECTED_REASONING,
        "private-rejected-signature",
        "private-guardrail-tenant",
        "accepted-private-reasoning",
        "accepted-private-signature",
        FEEDBACK,
    ] {
        assert!(
            !text.contains(marker),
            "public egress leaked candidate or feedback: {marker}"
        );
    }
}
