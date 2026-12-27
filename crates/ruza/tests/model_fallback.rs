//! Fallback models take over when a model fails before publishing output, and never after a reply
//! has started streaming.

use axum::{
    Json, Router,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::post,
};
use ruza::{
    AgentDefinition, AgentModel, LanguageModel, Registry, RunStatus, Runtime, StartRun, Target,
    TargetKind,
};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Clone, Copy)]
enum Behavior {
    RateLimited,
    /// Streams some text, then ends without finishing the message.
    BreaksMidReply,
    /// Ends after the first text fragment, before it would be published.
    BreaksImmediately,
    Answers(&'static str),
}

struct Fixture {
    base: String,
    hits: Arc<Mutex<usize>>,
    task: tokio::task::JoinHandle<()>,
}

fn sse(events: Vec<Value>) -> String {
    events
        .into_iter()
        .map(|event| format!("data: {event}\n\n"))
        .collect()
}

impl Fixture {
    async fn start(behavior: Behavior) -> Self {
        async fn respond(
            State((behavior, hits)): State<(Behavior, Arc<Mutex<usize>>)>,
            Json(_body): Json<Value>,
        ) -> Response {
            *hits.lock().unwrap() += 1;
            let start = json!({"type":"message_start","message":{"id":"m","type":"message","role":"assistant","model":"fixture","content":[],"usage":{"input_tokens":5,"output_tokens":0}}});
            match behavior {
                Behavior::RateLimited => (
                    StatusCode::TOO_MANY_REQUESTS,
                    Json(json!({"type":"error","error":{"type":"rate_limit_error","message":"slow down"}})),
                )
                    .into_response(),
                Behavior::BreaksMidReply => {
                    // The first text is flushed and published before the stream breaks off.
                    let head = sse(vec![
                        start,
                        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
                        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"partial answer "}}),
                    ]);
                    let body = futures::stream::unfold(Some(head), |state| async move {
                        match state {
                            Some(head) => Some((Ok::<_, std::io::Error>(head), None)),
                            None => {
                                tokio::time::sleep(Duration::from_millis(300)).await;
                                Option::None
                            }
                        }
                    });
                    (
                        [("content-type", "text/event-stream")],
                        axum::body::Body::from_stream(body),
                    )
                        .into_response()
                }
                Behavior::BreaksImmediately => (
                    [("content-type", "text/event-stream")],
                    sse(vec![
                        start,
                        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
                        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"partial "}}),
                    ]),
                )
                    .into_response(),
                Behavior::Answers(text) => (
                    [("content-type", "text/event-stream")],
                    sse(vec![
                        start,
                        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
                        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":text}}),
                        json!({"type":"content_block_stop","index":0}),
                        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":1}}),
                        json!({"type":"message_stop"}),
                    ]),
                )
                    .into_response(),
            }
        }
        let hits = Arc::new(Mutex::new(0));
        let router = Router::new()
            .route("/v1/messages", post(respond))
            .with_state((behavior, hits.clone()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        Self { base, hits, task }
    }

    fn model(&self, name: &str) -> AgentModel {
        let model = rig_core::providers::anthropic::AnthropicConfig::new("fixture-key")
            .with_base_url(&self.base)
            .client()
            .completion("fixture");
        AgentModel::instance(name, LanguageModel::from_rig(model))
    }

    fn hits(&self) -> usize {
        *self.hits.lock().unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn run_agent(definition: AgentDefinition) -> ruza::Run {
    let mut registry = Registry::new();
    registry.register_agent(definition).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "fallback",
            thread.id,
            Target::new(TargetKind::Agent, "agent"),
            json!("hello"),
        ))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let run = runtime.get_run(&run.id).await.unwrap();
            if !matches!(run.status, RunStatus::Waiting | RunStatus::Running) {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn a_rate_limited_model_hands_the_request_to_the_next_model() {
    let primary = Fixture::start(Behavior::RateLimited).await;
    let second = Fixture::start(Behavior::RateLimited).await;
    let third = Fixture::start(Behavior::Answers("from the third model")).await;
    let run = run_agent(
        AgentDefinition::new("agent", "1", primary.model("primary"))
            .with_fallback_models([second.model("second"), third.model("third")]),
    )
    .await;
    assert_eq!(run.status, RunStatus::Success, "{run:?}");
    assert_eq!(run.output, Some(json!("from the third model")));
    assert!(primary.hits() >= 1 && second.hits() >= 1);
    assert_eq!(third.hits(), 1);
}

#[tokio::test]
async fn without_fallbacks_the_provider_error_is_reported() {
    let primary = Fixture::start(Behavior::RateLimited).await;
    let run = run_agent(AgentDefinition::new("agent", "1", primary.model("primary"))).await;
    assert_eq!(run.status, RunStatus::Failed, "{run:?}");
    assert_eq!(run.error.unwrap().code, ruza::ErrorCode::ProviderRateLimit);
}

#[tokio::test]
async fn no_fallback_once_a_reply_has_started_streaming() {
    let primary = Fixture::start(Behavior::BreaksMidReply).await;
    let fallback = Fixture::start(Behavior::Answers("should not be used")).await;
    let run = run_agent(
        AgentDefinition::new("agent", "1", primary.model("primary"))
            .with_fallback_models([fallback.model("fallback")]),
    )
    .await;
    assert_ne!(run.status, RunStatus::Success, "{run:?}");
    assert_eq!(fallback.hits(), 0, "published output must not be replaced");
}

#[tokio::test]
async fn a_stream_that_breaks_before_publishing_still_falls_back() {
    // Text is published in short batches; a break inside the first batch publishes nothing.
    let primary = Fixture::start(Behavior::BreaksImmediately).await;
    let fallback = Fixture::start(Behavior::Answers("clean reply")).await;
    let run = run_agent(
        AgentDefinition::new("agent", "1", primary.model("primary"))
            .with_fallback_models([fallback.model("fallback")]),
    )
    .await;
    assert_eq!(run.status, RunStatus::Success, "{run:?}");
    assert_eq!(run.output, Some(json!("clean reply")));
}

#[tokio::test]
async fn scripted_models_are_rejected_as_fallbacks() {
    let primary = Fixture::start(Behavior::Answers("ok")).await;
    let mut registry = Registry::new();
    let error = registry
        .register_agent(
            AgentDefinition::new("agent", "1", primary.model("primary")).with_fallback_models([
                AgentModel::Scripted {
                    turns: vec![ruza::ScriptedTurn::text("x")],
                },
            ]),
        )
        .unwrap_err();
    assert!(matches!(error, ruza::Error::Invalid(_)));
}
