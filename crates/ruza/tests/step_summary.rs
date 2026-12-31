//! Summaries of the early steps of a long run, against a real HTTP model fixture.
#[path = "support/workspace.rs"]
mod workspace_support;

use axum::{Json, Router, extract::State, routing::post};
use ruza::{
    AgentDefinition, AgentModel, ContextBudget, EventKind, LanguageModel, ModelRef, Registry, Run,
    RunStatus, Runtime, StartRun, Target, TargetKind, memory::ConversationCompactionConfig,
};
use serde_json::{Value, json};
use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

const TASK: &str = "read every chunk";
const CHUNKS: usize = 14;
/// The first request that is close enough to the budget holds the results of this many calls.
const FIRST_SUMMARY_AT: usize = 7;
const ELIDED: &str = "was removed to fit the context window";

#[derive(Clone, Copy, PartialEq)]
enum Summarizer {
    Writes,
    /// The first call never gets an answer.
    HangsOnce,
    Rambles,
}

/// The model that calls the tools and the one that writes summaries, with what each received.
#[derive(Clone)]
struct Models {
    summarizer: Summarizer,
    /// Asks for a call that needs an approval at the first summary.
    pauses: bool,
    steps: Arc<Mutex<Vec<Value>>>,
    summaries: Arc<Mutex<Vec<Value>>>,
}

fn sse(block: Value, delta: Value, stop: &str) -> String {
    [
        json!({"type":"message_start","message":{"id":"m","type":"message","role":"assistant","model":"fixture","content":[],"usage":{"input_tokens":0,"output_tokens":0}}}),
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

fn call(id: usize, name: &str, input: Value) -> String {
    sse(
        json!({"type":"tool_use","id":format!("call-{id}"),"name":name,"input":{}}),
        json!({"type":"input_json_delta","partial_json":input.to_string()}),
        "tool_use",
    )
}

async fn step(
    State(models): State<Models>,
    Json(body): Json<Value>,
) -> impl axum::response::IntoResponse {
    let index = {
        let mut steps = models.steps.lock().unwrap();
        steps.push(body);
        steps.len() - 1
    };
    let reply = if index == CHUNKS {
        text("done")
    } else if models.pauses && index == FIRST_SUMMARY_AT {
        call(index, "read_secret_chunk", json!({"part": index}))
    } else {
        call(index, "read_chunk", json!({"part": index}))
    };
    ([("content-type", "text/event-stream")], reply)
}

async fn summarize(
    State(models): State<Models>,
    Json(body): Json<Value>,
) -> impl axum::response::IntoResponse {
    let number = {
        let mut summaries = models.summaries.lock().unwrap();
        summaries.push(body);
        summaries.len()
    };
    if models.summarizer == Summarizer::HangsOnce && number == 1 {
        std::future::pending::<()>().await;
    }
    let reply = if models.summarizer == Summarizer::Rambles {
        text("no idea")
    } else {
        let summary = json!({"summary": format!("SUMMARY-{number}")});
        call(0, "ruza_final", summary)
    };
    ([("content-type", "text/event-stream")], reply)
}

impl Models {
    async fn start(summarizer: Summarizer, pauses: bool) -> (Self, String) {
        let models = Self {
            summarizer,
            pauses,
            steps: Arc::default(),
            summaries: Arc::default(),
        };
        let router = Router::new()
            .route("/steps/v1/messages", post(step))
            .route("/summaries/v1/messages", post(summarize))
            .with_state(models.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        (models, base)
    }

    fn steps(&self) -> Vec<Value> {
        self.steps.lock().unwrap().clone()
    }

    fn summaries(&self) -> Vec<String> {
        let summaries = self.summaries.lock().unwrap();
        summaries.iter().map(Value::to_string).collect()
    }
}

fn model(base: &str, path: &str) -> AgentModel {
    let model = rig_core::providers::anthropic::AnthropicConfig::new("fixture-key")
        .with_base_url(format!("{base}/{path}"))
        .client()
        .completion("fixture");
    AgentModel::instance(format!("fixture-{path}"), LanguageModel::from_rig(model))
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct Chunk {
    part: usize,
}

/// About 1 600 tokens.
fn chunk(part: usize) -> String {
    (0..400)
        .map(|word| format!("part{part}-word{word} "))
        .collect()
}

/// While `patient` holds the runtime, a tool returns only when no summary is being written, so the
/// next request can use it.
type Patient = Arc<Mutex<Option<Runtime>>>;

async fn open(path: &Path, base: &str, patient: &Patient) -> Runtime {
    let mut registry = Registry::new();
    let small = ModelRef {
        id: "small".into(),
        version: "1".into(),
    };
    registry
        .register_model_source(small.clone(), "small", model(base, "summaries"))
        .unwrap();
    registry
        .set_conversation_compaction(
            ConversationCompactionConfig::new(small).with_summarize_runs(true),
        )
        .unwrap();
    for (name, require_approval) in [("read_chunk", false), ("read_secret_chunk", true)] {
        let patient = patient.clone();
        registry
            .register_async_tool(
                name,
                "1",
                require_approval,
                move |context: ruza::ToolContext, input: Chunk| {
                    let runtime = patient.lock().unwrap().clone();
                    async move {
                        if let Some(runtime) = runtime {
                            summaries_end(&runtime, context.run_id()).await;
                        }
                        Ok(Value::String(chunk(input.part)))
                    }
                },
            )
            .unwrap();
    }
    registry
        .register_agent(
            AgentDefinition::new("reader", "1", model(base, "steps"))
                .with_tools(["read_chunk", "read_secret_chunk"])
                .with_max_steps(CHUNKS + 2)
                .with_context_budget(ContextBudget::new(16_000)),
        )
        .unwrap();
    Runtime::open(path, registry).await.unwrap()
}

/// The runs that wrote summaries for a run.
async fn helpers(runtime: &Runtime, run: &ruza::RunId) -> Vec<Run> {
    let mut helpers = Vec::new();
    for entry in &runtime.get_run_usage(run).await.unwrap().runs[1..] {
        assert_eq!(entry.parent_run_id.as_ref(), Some(run));
        helpers.push(runtime.get_run(&entry.run_id).await.unwrap());
    }
    helpers
}

fn active(run: &Run) -> bool {
    matches!(run.status, RunStatus::Waiting | RunStatus::Running)
}

async fn summaries_end(runtime: &Runtime, run: &ruza::RunId) {
    let end = async {
        while helpers(runtime, run).await.iter().any(active) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), end)
        .await
        .expect("the summaries end");
}

async fn start(runtime: &Runtime) -> Run {
    let thread = runtime.create_thread(None, None).await.unwrap().id;
    let agent = Target::new(TargetKind::Agent, "reader");
    let request = StartRun::new("read", thread, agent, json!(TASK));
    runtime.start(request).await.unwrap()
}

async fn settled(runtime: &Runtime, run: &Run) -> Run {
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let run = runtime.get_run(&run.id).await.unwrap();
            if !active(&run) {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the run settles")
}

/// Which chunks a request holds in full, after checking that its messages are well formed.
fn chunks(request: &Value) -> Vec<usize> {
    let messages = request["messages"].as_array().unwrap();
    let (mut called, mut answered) = (Vec::new(), Vec::new());
    for (index, message) in messages.iter().enumerate() {
        assert_eq!(message["role"], ["user", "assistant"][index % 2]);
        for block in message["content"].as_array().unwrap() {
            match block["type"].as_str().unwrap() {
                "tool_use" => called.push(block["id"].clone()),
                "tool_result" => answered.push(block["tool_use_id"].clone()),
                _ => {}
            }
        }
    }
    assert_eq!(called, answered);
    assert!(messages[0].to_string().contains(TASK));
    let request = request.to_string();
    (0..CHUNKS)
        .filter(|part| request.contains(&chunk(*part)))
        .collect()
}

#[tokio::test]
async fn a_summary_replaces_the_oldest_steps_when_room_is_needed() {
    let (models, base) = Models::start(Summarizer::Writes, false).await;
    let dir = tempfile::tempdir().unwrap();
    let patient = Patient::default();
    let runtime = open(&dir.path().join("db"), &base, &patient).await;
    *patient.lock().unwrap() = Some(runtime.clone());
    let run = settled(&runtime, &start(&runtime).await).await;
    assert_eq!(run.status, RunStatus::Success, "{:?}", run.error);

    let steps = models.steps();
    assert_eq!(steps.len(), CHUNKS + 1);
    let mut summaries = Vec::new();
    for (index, request) in steps.iter().enumerate() {
        let all = request.to_string();
        assert!(!all.contains(ELIDED), "nothing had to be cut");
        assert!(!all.contains("were left out"));
        let known: Vec<usize> = (1..=9)
            .filter(|number| all.contains(&format!("SUMMARY-{number}")))
            .collect();
        assert!(known.len() <= 1, "a new summary replaces the one before it");
        let held = chunks(request);
        let first = held.first().copied().unwrap_or(index);
        assert_eq!(held, (first..index).collect::<Vec<_>>());
        assert_eq!(
            first == 0,
            known.is_empty(),
            "a chunk is held or summarized"
        );
        summaries.extend(known);
    }
    summaries.dedup();
    assert_eq!(summaries, [1, 2], "used one after the other");
    let unused = &steps[FIRST_SUMMARY_AT];
    assert!(!unused.to_string().contains("SUMMARY-1"));

    let asked = models.summaries();
    assert_eq!(asked.len(), 2);
    assert!(asked[0].contains(TASK) && asked[0].contains(r#"Calls read_chunk with {\"part\":0}"#));
    assert!(asked[0].contains(&chunk(0)) && !asked[0].contains(&chunk(FIRST_SUMMARY_AT - 1)));
    assert!(asked[1].contains("SUMMARY-1") && !asked[1].contains(&chunk(0)));

    assert_eq!(helpers(&runtime, &run.id).await.len(), 2);
    let events = runtime.events(&run.id, 0, 1_000).await.unwrap().events;
    let reports: Vec<&Value> = events
        .iter()
        .filter(|event| event.kind() == Some(EventKind::StepStart))
        .map(|event| &event.payload["context"])
        .collect();
    assert_eq!(reports[FIRST_SUMMARY_AT]["summarized_messages"], 0);
    assert!(reports[CHUNKS]["summarized_messages"].as_u64() > Some(10));
    assert!(reports.iter().all(|report| report["dropped_messages"] == 0));
    patient.lock().unwrap().take();
}

#[tokio::test]
async fn a_run_does_not_wait_for_a_summary_and_stops_it_at_its_end() {
    let (models, base) = Models::start(Summarizer::HangsOnce, false).await;
    let dir = tempfile::tempdir().unwrap();
    let runtime = open(&dir.path().join("db"), &base, &Patient::default()).await;
    let run = settled(&runtime, &start(&runtime).await).await;
    assert_eq!(run.status, RunStatus::Success, "{:?}", run.error);
    assert!(models.steps()[CHUNKS].to_string().contains(ELIDED));
    let summaries = helpers(&runtime, &run.id).await;
    assert_eq!(summaries.len(), 1, "one summary at a time");
    let summary = settled(&runtime, &summaries[0]).await;
    assert_eq!(summary.status, RunStatus::Canceled);
}

#[tokio::test]
async fn failed_summaries_are_given_up() {
    let (models, base) = Models::start(Summarizer::Rambles, false).await;
    let dir = tempfile::tempdir().unwrap();
    let patient = Patient::default();
    let runtime = open(&dir.path().join("db"), &base, &patient).await;
    *patient.lock().unwrap() = Some(runtime.clone());
    let run = settled(&runtime, &start(&runtime).await).await;
    assert_eq!(run.status, RunStatus::Success, "{:?}", run.error);
    assert!(models.steps()[CHUNKS].to_string().contains(ELIDED));
    let summaries = helpers(&runtime, &run.id).await;
    assert_eq!(summaries.len(), 2);
    assert!(summaries.iter().all(|run| run.status == RunStatus::Failed));
    patient.lock().unwrap().take();
}

#[tokio::test]
async fn a_restart_picks_up_the_same_summary() {
    let (models, base) = Models::start(Summarizer::HangsOnce, true).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let patient = Patient::default();
    let runtime = open(&path, &base, &patient).await;
    let run = settled(&runtime, &start(&runtime).await).await;
    assert_eq!(run.status, RunStatus::Suspended, "{:?}", run.error);
    assert_eq!(helpers(&runtime, &run.id).await.len(), 1);
    let asked = async {
        while models.summaries().is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), asked)
        .await
        .expect("the summary is asked for");
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;

    let runtime = open(&path, &base, &patient).await;
    summaries_end(&runtime, &run.id).await;
    let approval = &runtime.get_run(&run.id).await.unwrap().pending_approvals[0];
    runtime
        .approve_tool_call(&run.id, &approval.call_id)
        .await
        .unwrap();
    let run = settled(&runtime, &run).await;
    assert_eq!(run.status, RunStatus::Success, "{:?}", run.error);
    // The fixture numbers its answers; the first one never came.
    let next = models.steps()[FIRST_SUMMARY_AT + 1].to_string();
    assert!(next.contains("SUMMARY-2") && !next.contains(ELIDED));
    let first = &helpers(&runtime, &run.id).await[0];
    assert_eq!(first.status, RunStatus::Success);
}

/// Queued jobs and the internal agent's version are matched by the stored configuration.
#[test]
fn a_configuration_without_run_summaries_is_stored_as_before() {
    let small = ModelRef {
        id: "small".into(),
        version: "1".into(),
    };
    let config = ConversationCompactionConfig::new(small);
    let stored = serde_json::to_value(&config).unwrap();
    assert!(stored.get("summarize_runs").is_none());
    let read: ConversationCompactionConfig = serde_json::from_value(stored).unwrap();
    assert_eq!(read, config);
}
