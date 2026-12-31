//! Long threads are summarized in the background; later runs receive the summary plus the newer
//! messages instead of the full history, and every message reaches the model exactly once.

use axum::{Json, Router, extract::State, routing::post};
use ruza::{
    AgentDefinition, AgentModel, LanguageModel, Registry, RunStatus, Runtime, StartRun, Target,
    TargetKind,
    config::ModelRef,
    memory::{CompactionOutcome, ConversationCompactionConfig},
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

fn text_reply(text: &str) -> String {
    sse(vec![
        json!({"type":"message_start","message":{"id":"m","type":"message","role":"assistant","model":"fixture","content":[],"usage":{"input_tokens":10,"output_tokens":0}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":text}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":1}}),
        json!({"type":"message_stop"}),
    ])
}

fn summary_reply(summary: &str) -> String {
    sse(vec![
        json!({"type":"message_start","message":{"id":"s","type":"message","role":"assistant","model":"fixture","content":[],"usage":{"input_tokens":10,"output_tokens":0}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"summary-call","name":"ruza_final","input":{}}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":json!({"summary":summary}).to_string()}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":1}}),
        json!({"type":"message_stop"}),
    ])
}

#[derive(Default)]
struct Captured {
    chat: Vec<Value>,
    summaries: Vec<Value>,
}

struct Fixture {
    base: String,
    captured: Arc<Mutex<Captured>>,
    task: tokio::task::JoinHandle<()>,
}

fn is_summarizer(body: &Value) -> bool {
    body.to_string()
        .contains("running summary of a conversation")
}

impl Fixture {
    async fn start() -> Self {
        async fn respond(
            State(captured): State<Arc<Mutex<Captured>>>,
            Json(body): Json<Value>,
        ) -> impl axum::response::IntoResponse {
            let mut captured = captured.lock().unwrap();
            let reply = if is_summarizer(&body) {
                captured.summaries.push(body);
                summary_reply(&format!("SUMMARY-{}", captured.summaries.len()))
            } else {
                captured.chat.push(body);
                text_reply(&format!("reply {}", captured.chat.len()))
            };
            ([("content-type", "text/event-stream")], reply)
        }
        let captured = Arc::new(Mutex::new(Captured::default()));
        let router = Router::new()
            .route("/v1/messages", post(respond))
            .with_state(captured.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        Self {
            base,
            captured,
            task,
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn model(base: &str) -> AgentModel {
    let model = rig_core::providers::anthropic::AnthropicConfig::new("fixture-key")
        .with_base_url(base)
        .client()
        .completion("fixture");
    AgentModel::instance("compaction-fixture", LanguageModel::from_rig(model))
}

fn turn_text(turn: usize) -> String {
    (0..400)
        .map(|word| format!("turn{turn}-word{word} "))
        .collect()
}

/// Every text block a chat request sends, in order.
fn request_texts(body: &Value) -> Vec<String> {
    body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|message| match &message["content"] {
            Value::String(text) => vec![text.clone()],
            Value::Array(blocks) => blocks
                .iter()
                .filter_map(|block| block["text"].as_str().map(str::to_owned))
                .collect(),
            _ => Vec::new(),
        })
        .collect()
}

async fn settle(runtime: &Runtime, id: &ruza::RunId) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if !matches!(run.status, RunStatus::Waiting | RunStatus::Running) {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("run did not settle")
}

async fn open(fixture: &Fixture, dir: &std::path::Path, compact_at: u64) -> Runtime {
    let mut registry = Registry::new();
    let reference = ModelRef {
        id: "summarizer".into(),
        version: "1".into(),
    };
    registry
        .register_model_source(reference.clone(), "summarizer", model(&fixture.base))
        .unwrap();
    registry
        .set_conversation_compaction(
            ConversationCompactionConfig::new(reference)
                .with_compact_at_tokens(compact_at)
                .with_keep_recent_messages(2),
        )
        .unwrap();
    registry
        .register_agent(AgentDefinition::new("chat", "1", model(&fixture.base)))
        .unwrap();
    Runtime::open(dir.join("db"), registry).await.unwrap()
}

async fn say(runtime: &Runtime, thread: &str, turn: usize) {
    let run = runtime
        .start(StartRun::new(
            format!("turn-{turn}"),
            thread,
            Target::new(TargetKind::Agent, "chat"),
            json!(turn_text(turn)),
        ))
        .await
        .unwrap();
    assert_eq!(settle(runtime, &run.id).await.status, RunStatus::Success);
}

async fn wait_for_summary(
    runtime: &Runtime,
    thread: &ruza::ThreadId,
    count: usize,
) -> Vec<ruza::Message> {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let summaries: Vec<ruza::Message> = runtime
                .messages(thread)
                .await
                .unwrap()
                .into_iter()
                .filter(|message| message.role == "summary")
                .collect();
            if summaries.len() >= count {
                return summaries;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("summary was not written")
}

#[tokio::test]
async fn long_threads_are_summarized_and_later_requests_use_the_summary() {
    let fixture = Fixture::start().await;
    let dir = tempfile::tempdir().unwrap();
    // One turn (prompt plus reply) holds between 1 000 and 2 000 tokens, so every second
    // unsummarized turn crosses the threshold.
    let runtime = open(&fixture, dir.path(), 2_000).await;
    let thread = runtime.create_thread(None, None).await.unwrap().id;

    say(&runtime, &thread, 1).await;
    say(&runtime, &thread, 2).await;
    let summaries = wait_for_summary(&runtime, &thread, 1).await;
    let summary = &summaries[0];
    assert_eq!(summary.content["text"], "SUMMARY-1");
    assert_eq!(summary.content["previous"], Value::Null);
    // The two most recent messages stay verbatim; the first turn is covered.
    assert_eq!(summary.content["summarized_messages"], 2);
    {
        let captured = fixture.captured.lock().unwrap();
        let input = captured.summaries[0].to_string();
        assert!(input.contains("turn1-word0"));
        assert!(
            !input.contains("turn2-word0"),
            "recent messages are not folded"
        );
    }

    // The next request carries the summary and the uncovered messages, not the covered ones.
    say(&runtime, &thread, 3).await;
    let request = fixture
        .captured
        .lock()
        .unwrap()
        .chat
        .last()
        .unwrap()
        .clone();
    let texts = request_texts(&request).join("\n");
    assert!(texts.contains("SUMMARY-1"));
    assert!(!texts.contains("turn1-word0"));
    assert!(texts.contains("turn2-word0") && texts.contains("turn3-word0"));
    let roles: Vec<&str> = request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|message| message["role"].as_str().unwrap())
        .collect();
    assert_eq!(roles.first(), Some(&"user"));
    assert!(roles.windows(2).all(|pair| pair[0] != pair[1]), "{roles:?}");

    // Turn three pushed the uncovered part past the threshold again: the next summary folds the
    // previous one in, and only the newest one is used afterwards.
    let summaries = wait_for_summary(&runtime, &thread, 2).await;
    assert_eq!(summaries[1].content["previous"], json!(summary.id));
    assert!(
        fixture.captured.lock().unwrap().summaries[1]
            .to_string()
            .contains("SUMMARY-1")
    );
    say(&runtime, &thread, 4).await;
    let request = fixture
        .captured
        .lock()
        .unwrap()
        .chat
        .last()
        .unwrap()
        .clone();
    let texts = request_texts(&request).join("\n");
    assert!(texts.contains("SUMMARY-2") && !texts.contains("SUMMARY-1"));
    assert!(!texts.contains("turn2-word0"));
    assert!(texts.contains("turn3-word0") && texts.contains("turn4-word0"));
}

#[tokio::test]
async fn manual_compaction_survives_restart_and_skips_short_threads() {
    let fixture = Fixture::start().await;
    let dir = tempfile::tempdir().unwrap();
    let runtime = open(&fixture, dir.path(), 1_000_000).await;
    let thread = runtime.create_thread(None, None).await.unwrap().id;
    say(&runtime, &thread, 1).await;
    // Only the two protected recent messages exist: nothing to fold.
    assert_eq!(runtime.compact_thread(&thread).await.unwrap(), None);

    say(&runtime, &thread, 2).await;
    let Some(CompactionOutcome::Summarized(summary)) =
        runtime.compact_thread(&thread).await.unwrap()
    else {
        panic!("expected a summary");
    };
    assert_eq!(summary.role, "summary");
    assert_eq!(summary.content["summarized_messages"], 2);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);

    // A fresh process reads the stored summary at admission.
    let runtime = open(&fixture, dir.path(), 1_000_000).await;
    say(&runtime, &thread, 3).await;
    let request = fixture
        .captured
        .lock()
        .unwrap()
        .chat
        .last()
        .unwrap()
        .clone();
    let texts = request_texts(&request).join("\n");
    assert!(texts.contains("SUMMARY-1"));
    assert!(!texts.contains("turn1-word0"));
    assert!(texts.contains("turn2-word0") && texts.contains("turn3-word0"));
    assert!(
        runtime
            .compact_thread(&"missing-thread".into())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn images_are_named_in_summaries_and_do_not_trigger_them_by_their_size() {
    let fixture = Fixture::start().await;
    let dir = tempfile::tempdir().unwrap();
    let runtime = open(&fixture, dir.path(), 4_000).await;
    let thread = runtime.create_thread(None, None).await.unwrap().id;
    for (id, input) in [
        (
            "image",
            json!([
                {"type": "text", "text": "what is this?"},
                {"type": "image", "data": "QUJD".repeat(75_000), "media_type": "image/png"},
            ]),
        ),
        ("next", json!("and on the left?")),
    ] {
        let run = runtime
            .generate_agent(StartRun::new(
                id,
                &thread,
                Target::new(TargetKind::Agent, "chat"),
                input,
            ))
            .await
            .unwrap();
        assert_eq!(run.status, RunStatus::Success, "{:?}", run.error);
    }
    // The model still sees the image on the next turn.
    let chat = fixture.captured.lock().unwrap().chat[1].to_string();
    assert!(chat.contains("QUJDQUJD"));

    runtime.compact_thread(&thread).await.unwrap().unwrap();
    let captured = fixture.captured.lock().unwrap();
    assert_eq!(captured.summaries.len(), 1, "only the requested summary");
    let input = captured.summaries[0].to_string();
    assert!(input.contains("[image]") && input.contains("what is this?"));
    assert!(!input.contains("QUJDQUJD"));
}
