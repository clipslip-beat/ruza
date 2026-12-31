//! A model call survives passing provider failures, gives up on lasting ones, and never repeats a
//! tool or a published reply. Anthropic requests mark the prompt prefix that later calls reuse.

use axum::{
    Json, Router,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::post,
};
use ruza::{
    AgentDefinition, AgentModel, ErrorCode, ModelSettings, Registry, RunStatus, Runtime, StartRun,
    Target, TargetKind,
};
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

#[derive(Clone)]
enum Reply {
    /// HTTP status, `Retry-After`, provider error type.
    Error(u16, Option<&'static str>, &'static str),
    Text(&'static str),
    Tool,
    /// Accepts the request, then fails inside the stream before any text.
    OverloadedInStream,
}

#[derive(Clone)]
struct Provider {
    replies: Arc<Mutex<VecDeque<Reply>>>,
    requests: Arc<Mutex<Vec<Value>>>,
}

fn sse(events: &[Value]) -> Response {
    let body: String = events
        .iter()
        .map(|event| {
            format!(
                "event: {}\ndata: {event}\n\n",
                event["type"].as_str().unwrap()
            )
        })
        .collect();
    ([("content-type", "text/event-stream")], body).into_response()
}

async fn respond(State(provider): State<Provider>, Json(body): Json<Value>) -> Response {
    provider.requests.lock().unwrap().push(body);
    let reply = provider
        .replies
        .lock()
        .unwrap()
        .pop_front()
        .expect("unexpected model request");
    let start = json!({"type":"message_start","message":{"id":"m","type":"message","role":"assistant","model":"fixture","content":[],"usage":{"input_tokens":5,"cache_read_input_tokens":90,"cache_creation_input_tokens":5,"output_tokens":0}}});
    let finish = |reason: &str| json!({"type":"message_delta","delta":{"stop_reason":reason},"usage":{"output_tokens":1}});
    match reply {
        Reply::Error(status, retry_after, kind) => {
            let mut response = (
                StatusCode::from_u16(status).unwrap(),
                Json(json!({"type":"error","error":{"type":kind,"message":"private"}})),
            )
                .into_response();
            if let Some(value) = retry_after {
                response
                    .headers_mut()
                    .insert("retry-after", value.parse().unwrap());
            }
            response
        }
        Reply::Text(text) => sse(&[
            start,
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":text}}),
            json!({"type":"content_block_stop","index":0}),
            finish("end_turn"),
            json!({"type":"message_stop"}),
        ]),
        Reply::Tool => sse(&[
            start,
            json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_1","name":"count","input":{}}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{}"}}),
            json!({"type":"content_block_stop","index":0}),
            finish("tool_use"),
            json!({"type":"message_stop"}),
        ]),
        Reply::OverloadedInStream => sse(&[
            start,
            json!({"type":"error","error":{"type":"overloaded_error","message":"private"}}),
        ]),
    }
}

struct Fixture {
    provider: Provider,
    runtime: Runtime,
    thread: ruza::ThreadId,
    tool_runs: Arc<AtomicUsize>,
    server: tokio::task::JoinHandle<()>,
    _dir: tempfile::TempDir,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Fixture {
    async fn new(
        replies: impl IntoIterator<Item = Reply>,
        configure: impl FnOnce(AgentDefinition) -> AgentDefinition,
    ) -> Self {
        let provider = Provider {
            replies: Arc::new(Mutex::new(replies.into_iter().collect())),
            requests: Default::default(),
        };
        let router = Router::new()
            .route("/v1/messages", post(respond))
            .with_state(provider.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let model = AgentModel::Router(
            ruza::ModelRouterConfig::new("anthropic/fixture")
                .with_api_key("fixture-key")
                .with_base_url(base),
        );
        let tool_runs = Arc::new(AtomicUsize::new(0));
        let runs = tool_runs.clone();
        let mut registry = Registry::new();
        registry
            .register_tool::<Value, Value, _>("count", "1", false, move |_, _| {
                Ok(json!(runs.fetch_add(1, Ordering::SeqCst) + 1))
            })
            .unwrap();
        registry
            .register_agent(configure(
                AgentDefinition::new("agent", "1", model).with_instructions("be brief"),
            ))
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("db"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap().id;
        Self {
            provider,
            runtime,
            thread,
            tool_runs,
            server,
            _dir: dir,
        }
    }

    async fn start(&self, request: &str) -> ruza::Run {
        self.runtime
            .start(StartRun::new(
                request,
                self.thread.clone(),
                Target::new(TargetKind::Agent, "agent"),
                json!("hello"),
            ))
            .await
            .unwrap()
    }

    async fn finish(&self, run: &ruza::Run) -> ruza::Run {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let run = self.runtime.get_run(&run.id).await.unwrap();
                if !matches!(run.status, RunStatus::Waiting | RunStatus::Running) {
                    return run;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }

    async fn run(&self) -> ruza::Run {
        let run = self.start("first").await;
        self.finish(&run).await
    }

    fn requests(&self) -> Vec<Value> {
        self.provider.requests.lock().unwrap().clone()
    }
}

fn retries(count: u32) -> impl FnOnce(AgentDefinition) -> AgentDefinition {
    move |agent| agent.with_model_settings(ModelSettings::default().with_max_retries(count))
}

#[tokio::test]
async fn passing_failures_are_retried_with_the_same_request() {
    let fixture = Fixture::new(
        [
            Reply::Error(429, Some("0"), "rate_limit_error"),
            Reply::Error(529, Some("0"), "overloaded_error"),
            Reply::Text("done"),
        ],
        // Practically no step timeout; the deadline arithmetic must cope.
        |agent| agent.with_model_settings(ModelSettings::default().with_step_timeout_ms(u64::MAX)),
    )
    .await;
    let run = fixture.run().await;
    assert_eq!(run.status, RunStatus::Success, "{run:?}");
    assert_eq!(run.output, Some(json!("done")));
    let requests = fixture.requests();
    assert_eq!(requests.len(), 3);
    assert!(requests.iter().all(|request| request == &requests[0]));
}

#[tokio::test]
async fn an_overload_reported_inside_the_stream_is_retried() {
    let fixture = Fixture::new([Reply::OverloadedInStream, Reply::Text("done")], |agent| {
        agent
    })
    .await;
    let run = fixture.run().await;
    assert_eq!(run.status, RunStatus::Success, "{run:?}");
    assert_eq!(fixture.requests().len(), 2);
}

#[tokio::test]
async fn a_retry_between_steps_never_repeats_the_tool() {
    let fixture = Fixture::new(
        [
            Reply::Tool,
            Reply::Error(503, Some("0"), "api_error"),
            Reply::Text("done"),
        ],
        |agent| agent.with_tools(["count"]),
    )
    .await;
    let run = fixture.run().await;
    assert_eq!(run.status, RunStatus::Success, "{run:?}");
    assert_eq!(fixture.tool_runs.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.requests().len(), 3);
}

#[tokio::test]
async fn retries_stop_at_the_limit_and_skip_lasting_failures() {
    let limited = || Reply::Error(429, Some("0"), "rate_limit_error");
    for (replies, allowed, expected_requests, code) in [
        (vec![limited(); 4], 2, 3, ErrorCode::ProviderRateLimit),
        (vec![limited(); 4], 0, 1, ErrorCode::ProviderRateLimit),
        // Waiting an hour is the caller's decision, not something to do silently.
        (
            vec![Reply::Error(429, Some("3600"), "rate_limit_error")],
            2,
            1,
            ErrorCode::ProviderRateLimit,
        ),
        (
            vec![Reply::Error(429, Some("0"), "insufficient_quota")],
            2,
            1,
            ErrorCode::ProviderRateLimit,
        ),
        (
            vec![Reply::Error(400, Some("0"), "invalid_request_error")],
            2,
            1,
            ErrorCode::ProviderError,
        ),
        (
            vec![Reply::Error(401, Some("0"), "authentication_error")],
            2,
            1,
            ErrorCode::ProviderAuth,
        ),
    ] {
        let fixture = Fixture::new(replies, retries(allowed)).await;
        let run = fixture.run().await;
        assert_eq!(run.status, RunStatus::Failed, "{run:?}");
        assert_eq!(run.error.unwrap().code, code);
        assert_eq!(fixture.requests().len(), expected_requests);
    }
}

#[tokio::test]
async fn a_wait_past_the_step_timeout_reports_the_provider_error() {
    let fixture = Fixture::new(
        [Reply::Error(429, Some("30"), "rate_limit_error")],
        |agent| agent.with_model_settings(ModelSettings::default().with_step_timeout_ms(5_000)),
    )
    .await;
    let started = Instant::now();
    let run = fixture.run().await;
    assert_eq!(run.error.unwrap().code, ErrorCode::ProviderRateLimit);
    assert!(started.elapsed() < Duration::from_secs(4));
}

#[tokio::test]
async fn canceling_ends_a_retry_wait_at_once() {
    let fixture = Fixture::new(
        [Reply::Error(429, Some("30"), "rate_limit_error")],
        |agent| agent,
    )
    .await;
    let run = fixture.start("first").await;
    while fixture.requests().is_empty() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    let current = fixture.runtime.get_run(&run.id).await.unwrap();
    assert_eq!(current.status, RunStatus::Running, "still waiting to retry");
    let started = Instant::now();
    fixture.runtime.cancel(&run.id).await.unwrap();
    assert_eq!(fixture.finish(&run).await.status, RunStatus::Canceled);
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(fixture.requests().len(), 1);
}

fn marked(block: &Value) -> bool {
    block["cache_control"] == json!({"type":"ephemeral"})
}

#[tokio::test]
async fn anthropic_requests_mark_the_prefix_the_next_step_reuses() {
    let fixture = Fixture::new([Reply::Tool, Reply::Text("done")], |agent| {
        agent.with_tools(["count"])
    })
    .await;
    let run = fixture.run().await;
    assert_eq!(run.status, RunStatus::Success, "{run:?}");
    let requests = fixture.requests();
    assert_eq!(requests.len(), 2);
    for request in &requests {
        assert!(marked(request["tools"].as_array().unwrap().last().unwrap()));
        assert!(marked(
            request["system"].as_array().unwrap().last().unwrap()
        ));
        let message = request["messages"].as_array().unwrap().last().unwrap();
        assert!(marked(
            message["content"].as_array().unwrap().last().unwrap()
        ));
        assert_eq!(request.to_string().matches("cache_control").count(), 3);
    }
    // Cached tokens still count as input, so token budgets see the real prompt size.
    let page = fixture.runtime.events(&run.id, 0, 1000).await.unwrap();
    let finish = page
        .events
        .iter()
        .find(|event| event.event_type == "step-finish")
        .unwrap();
    assert_eq!(finish.payload["usage"]["input_tokens"], 100);
    assert_eq!(finish.payload["usage"]["cached_input_tokens"], 90);
}

#[tokio::test]
async fn a_one_shot_call_does_not_pay_for_a_cache_until_the_thread_continues() {
    let fixture = Fixture::new([Reply::Text("one"), Reply::Text("two")], |agent| agent).await;
    fixture.run().await;
    let second = fixture.start("second").await;
    fixture.finish(&second).await;
    let requests = fixture.requests();
    assert_eq!(requests[0].to_string().matches("cache_control").count(), 0);
    assert_eq!(requests[1].to_string().matches("cache_control").count(), 2);
}
