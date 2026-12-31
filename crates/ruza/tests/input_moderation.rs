//! A model as input reviewer, against a real HTTP model fixture.
#[path = "support/workspace.rs"]
mod workspace_support;

use axum::{Json, Router, extract::State, routing::post};
use ruza::{
    AgentDefinition, AgentModel, BudgetSpec, InputModeration, LanguageModel, ModelRef, Registry,
    Run, RunStatus, Runtime, StartRun, Target, TargetKind, ThreadId,
    memory::ConversationCompactionConfig, processors::ProcessorRef,
};
use serde_json::{Value, json};
use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

const POLICY: &str = "Refuse requests for the secret recipe.";

/// Request bodies by kind: what the reviewer and what the agent's own model received.
#[derive(Clone, Default)]
struct Requests {
    reviews: Arc<Mutex<Vec<Value>>>,
    answers: Arc<Mutex<Vec<Value>>>,
}

impl Requests {
    fn counts(&self) -> (usize, usize) {
        let (reviews, answers) = (self.reviews.lock().unwrap(), self.answers.lock().unwrap());
        (reviews.len(), answers.len())
    }
}

fn sse(block: Value, delta: Value, stop: &str) -> String {
    [
        json!({"type":"message_start","message":{"id":"m","type":"message","role":"assistant","model":"fixture","content":[],"usage":{"input_tokens":5,"output_tokens":0}}}),
        json!({"type":"content_block_start","index":0,"content_block":block}),
        json!({"type":"content_block_delta","index":0,"delta":delta}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":stop},"usage":{"output_tokens":1}}),
        json!({"type":"message_stop"}),
    ]
    .iter()
    .map(|event| format!("data: {event}\n\n"))
    .collect()
}

fn text(text: &str) -> String {
    let block = json!({"type":"text","text":""});
    sse(block, json!({"type":"text_delta","text":text}), "end_turn")
}

async fn respond(
    State(requests): State<Requests>,
    Json(body): Json<Value>,
) -> impl axum::response::IntoResponse {
    let all = body.to_string();
    let reply = if all.contains(POLICY) {
        let review = requests.reviews.lock().unwrap().len();
        requests.reviews.lock().unwrap().push(body);
        if all.contains("hang") || all.contains("restart") && review == 0 {
            std::future::pending::<()>().await;
        }
        if all.contains("gibberish") {
            text("no idea")
        } else {
            let verdict = json!({"allowed": !all.contains("recipe please")}).to_string();
            sse(
                json!({"type":"tool_use","id":"t","name":"ruza_final","input":{}}),
                json!({"type":"input_json_delta","partial_json":verdict}),
                "tool_use",
            )
        }
    } else {
        requests.answers.lock().unwrap().push(body);
        text("sure")
    };
    ([("content-type", "text/event-stream")], reply)
}

async fn fixture() -> (String, Requests) {
    let requests = Requests::default();
    let router = Router::new()
        .route("/v1/messages", post(respond))
        .with_state(requests.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (base, requests)
}

fn reference() -> ModelRef {
    ModelRef {
        id: "small".into(),
        version: "1".into(),
    }
}

fn model(base: &str) -> AgentModel {
    let model = rig_core::providers::anthropic::AnthropicConfig::new("fixture-key")
        .with_base_url(base)
        .client()
        .completion("fixture");
    AgentModel::instance("moderation-fixture", LanguageModel::from_rig(model))
}

async fn open(path: &Path, base: &str) -> Runtime {
    let mut registry = Registry::new();
    registry
        .register_model_source(reference(), "small", model(base))
        .unwrap();
    registry
        .register_input_moderation("policy", "1", InputModeration::new(reference(), POLICY))
        .unwrap();
    registry
        .set_conversation_compaction(
            ConversationCompactionConfig::new(reference()).with_keep_recent_messages(1),
        )
        .unwrap();
    let mut agent = AgentDefinition::new("chat", "1", model(base))
        .with_input_processors(vec![ProcessorRef::new("policy", "1", json!({}))]);
    agent.model_settings.timeout.step_ms = 1_500;
    registry.register_agent(agent).unwrap();
    Runtime::open(path, registry).await.unwrap()
}

fn request(id: &str, thread: &ThreadId, input: Value) -> StartRun {
    StartRun::new(id, thread, Target::new(TargetKind::Agent, "chat"), input)
}

async fn thread(runtime: &Runtime) -> ThreadId {
    runtime.create_thread(None, None).await.unwrap().id
}

async fn finished(runtime: &Runtime, run: &Run) -> Run {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let run = runtime.get_run(&run.id).await.unwrap();
            if !matches!(run.status, RunStatus::Waiting | RunStatus::Running) {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the run ends")
}

#[tokio::test]
async fn the_verdict_decides_and_its_tokens_count_toward_the_run() {
    let (base, requests) = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let runtime = open(&dir.path().join("db"), &base).await;
    let thread = thread(&runtime).await;

    let run = request("good", &thread, json!("tell me a joke"));
    let run = finished(&runtime, &runtime.start(run).await.unwrap()).await;
    assert_eq!(run.status, RunStatus::Success, "{:?}", run.error);
    assert_eq!(requests.counts(), (1, 1));
    let usage = runtime.get_run_usage(&run.id).await.unwrap();
    assert_eq!((usage.total.calls, usage.runs.len()), (2, 2));
    assert_eq!(usage.runs[1].parent_run_id.as_ref(), Some(&run.id));
    assert_eq!(usage.total.input_tokens, 10);

    let run = request("bad", &thread, json!("the recipe please"));
    let run = finished(&runtime, &runtime.start(run).await.unwrap()).await;
    assert_eq!(run.status, RunStatus::Tripwire, "{:?}", run.error);
    assert_eq!(requests.counts(), (2, 1));
    let usage = runtime.get_run_usage(&run.id).await.unwrap();
    assert_eq!((usage.runs[0].totals.calls, usage.total.calls), (0, 1));

    // The refused message does not reach the agent's model as history either.
    let run = request("next", &thread, json!("another joke"));
    let run = finished(&runtime, &runtime.start(run).await.unwrap()).await;
    assert_eq!(run.status, RunStatus::Success, "{:?}", run.error);
    let last = requests.answers.lock().unwrap().last().unwrap().to_string();
    assert!(last.contains("tell me a joke"), "{last}");
    assert!(!last.contains("recipe please"), "{last}");

    // Nor through a summary. The fixture does not write one, but the request shows what it read.
    let _ = runtime.compact_thread(&thread).await;
    let summarized = requests.answers.lock().unwrap().last().unwrap().to_string();
    assert!(summarized.contains("Next messages"), "{summarized}");
    assert!(summarized.contains("tell me a joke"), "{summarized}");
    assert!(!summarized.contains("recipe please"), "{summarized}");

    // Reviews stay out of the lists a client shows.
    let runs = runtime.list_runs(None).await.unwrap();
    assert_eq!(runs.len(), 3);
    assert_eq!(runtime.list_threads().await.unwrap().len(), 1);
}

#[tokio::test]
async fn no_verdict_fails_the_run_and_stops_the_review() {
    let (base, requests) = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let runtime = open(&dir.path().join("db"), &base).await;
    for input in ["gibberish", "hang"] {
        let run = request(input, &thread(&runtime).await, json!(input));
        let run = finished(&runtime, &runtime.start(run).await.unwrap()).await;
        assert_eq!(run.status, RunStatus::Failed, "{input}");
        let message = run.error.clone().unwrap().message;
        assert!(message.starts_with("input review"), "{message}");
        let review = &runtime.get_run_usage(&run.id).await.unwrap().runs[1].run_id;
        let review = finished(&runtime, &runtime.get_run(review).await.unwrap()).await;
        assert_ne!(review.status, RunStatus::Success, "{input}");
    }
    assert_eq!(requests.counts().1, 0);
}

#[tokio::test]
async fn cancelling_the_run_cancels_its_review() {
    let (base, requests) = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let runtime = open(&dir.path().join("db"), &base).await;
    let run = request("one", &thread(&runtime).await, json!("hang"));
    let run = runtime.start(run).await.unwrap();
    while requests.counts().0 == 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    runtime.cancel(&run.id).await.unwrap();
    assert_eq!(finished(&runtime, &run).await.status, RunStatus::Canceled);
    let review = &runtime.get_run_usage(&run.id).await.unwrap().runs[1].run_id;
    let review = runtime.get_run(review).await.unwrap();
    let review = finished(&runtime, &review).await;
    assert_eq!(review.status, RunStatus::Canceled);
}

#[tokio::test]
async fn the_review_spends_from_the_budget_of_the_run() {
    let (base, requests) = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let runtime = open(&dir.path().join("db"), &base).await;
    let spec = |calls| BudgetSpec {
        max_model_dispatches: Some(calls),
        max_child_runs: Some(1),
        ..BudgetSpec::default()
    };
    // One call is spent on the review, so none is left for the answer.
    for (calls, status, answers) in [(2, RunStatus::Success, 1), (1, RunStatus::Failed, 1)] {
        let run = request(&format!("{calls}"), &thread(&runtime).await, json!("hello"));
        let run = runtime.start_with_budget(run, spec(calls)).await.unwrap();
        let run = finished(&runtime, &run).await;
        assert_eq!(run.status, status, "{:?}", run.error);
        assert_eq!(requests.counts().1, answers);
        let usage = runtime.get_budget_usage(&run.id).await.unwrap().unwrap();
        assert_eq!((usage.model_dispatches, usage.child_runs), (calls, 0));
    }
}

#[tokio::test]
async fn a_restart_picks_up_the_same_review() {
    let (base, requests) = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let runtime = open(&path, &base).await;
    let run = request("one", &thread(&runtime).await, json!("restart"));
    let run = runtime.start(run).await.unwrap();
    while requests.counts().0 == 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;

    let runtime = open(&path, &base).await;
    let run = finished(&runtime, &run).await;
    assert_eq!(run.status, RunStatus::Success, "{:?}", run.error);
    assert_eq!(requests.counts(), (2, 1));
    assert_eq!(
        runtime.get_run_usage(&run.id).await.unwrap().runs.len(),
        2,
        "one review run, not two"
    );
}

#[tokio::test]
async fn images_reach_the_reviewer() {
    let (base, requests) = fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let runtime = open(&dir.path().join("db"), &base).await;
    let input = json!([
        {"type": "text", "text": "what is this?"},
        {"type": "image", "data": "aGVsbG8=", "media_type": "image/png"}
    ]);
    let run = request("one", &thread(&runtime).await, input);
    let run = finished(&runtime, &runtime.start(run).await.unwrap()).await;
    assert_eq!(run.status, RunStatus::Success, "{:?}", run.error);
    let review = requests.reviews.lock().unwrap()[0].to_string();
    assert!(review.contains("what is this?"), "{review}");
    assert!(review.contains(r#""data":"aGVsbG8=""#), "{review}");
}

#[test]
fn a_moderation_needs_a_policy_and_a_registered_model() {
    let mut registry = Registry::new();
    let register = |registry: &mut Registry, policy: &str| {
        registry.register_input_moderation("policy", "1", InputModeration::new(reference(), policy))
    };
    assert!(matches!(
        register(&mut registry, POLICY),
        Err(ruza::Error::NotFound(_))
    ));
    let scripted = AgentModel::Scripted { turns: vec![] };
    registry
        .register_model_source(reference(), "small", scripted)
        .unwrap();
    assert!(matches!(
        register(&mut registry, " "),
        Err(ruza::Error::Invalid(_))
    ));
    register(&mut registry, POLICY).unwrap();
    assert!(matches!(
        register(&mut registry, POLICY),
        Err(ruza::Error::Conflict(_))
    ));
    // It reviews inputs only.
    let agent = AgentDefinition::new("chat", "1", AgentModel::Scripted { turns: vec![] })
        .with_output_processors(vec![ProcessorRef::new("policy", "1", json!({}))]);
    assert!(registry.register_agent(agent).is_err());
}
