//! Threads with a placeholder title get a model-written title after their first turn; titles a
//! person chose are kept, and each thread is titled at most once.

use axum::{Json, Router, extract::State, routing::post};
use ruza::{
    AgentDefinition, AgentModel, LanguageModel, Registry, RunStatus, Runtime, StartRun, Target,
    TargetKind, config::ModelRef, memory::ThreadTitleConfig,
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

fn reply(title: Option<&str>) -> String {
    let start = json!({"type":"message_start","message":{"id":"m","type":"message","role":"assistant","model":"fixture","content":[],"usage":{"input_tokens":5,"output_tokens":0}}});
    let body = match title {
        Some(title) => vec![
            json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"t","name":"ruza_final","input":{}}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":json!({"title":title}).to_string()}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":1}}),
        ],
        None => vec![
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"sure"}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":1}}),
        ],
    };
    let mut events = vec![start];
    events.extend(body);
    events.push(json!({"type":"message_stop"}));
    sse(events)
}

async fn fixture() -> (String, Arc<Mutex<usize>>, tokio::task::JoinHandle<()>) {
    async fn respond(
        State(titles): State<Arc<Mutex<usize>>>,
        Json(body): Json<Value>,
    ) -> impl axum::response::IntoResponse {
        let titler = body.to_string().contains("Write a short title");
        let text = if titler {
            *titles.lock().unwrap() += 1;
            reply(Some("\"Fix the flaky login test.\""))
        } else {
            reply(None)
        };
        ([("content-type", "text/event-stream")], text)
    }
    let titles = Arc::new(Mutex::new(0));
    let router = Router::new()
        .route("/v1/messages", post(respond))
        .with_state(titles.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (base, titles, task)
}

fn model(base: &str) -> AgentModel {
    let model = rig_core::providers::anthropic::AnthropicConfig::new("fixture-key")
        .with_base_url(base)
        .client()
        .completion("fixture");
    AgentModel::instance("title-fixture", LanguageModel::from_rig(model))
}

async fn say(runtime: &Runtime, thread: &str, id: &str, text: &str) {
    let run = runtime
        .start(StartRun::new(
            id,
            thread,
            Target::new(TargetKind::Agent, "chat"),
            json!(text),
        ))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let run = runtime.get_run(&run.id).await.unwrap();
            if !matches!(run.status, RunStatus::Waiting | RunStatus::Running) {
                assert_eq!(run.status, RunStatus::Success, "{run:?}");
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

async fn title_of(runtime: &Runtime, thread: &ruza::ThreadId) -> String {
    runtime.get_thread(thread).await.unwrap().title
}

#[tokio::test]
async fn placeholder_titles_are_replaced_once_and_chosen_titles_are_kept() {
    let (base, titles, server) = fixture().await;
    let mut registry = Registry::new();
    let reference = ModelRef {
        id: "titler".into(),
        version: "1".into(),
    };
    registry
        .register_model_source(reference.clone(), "titler", model(&base))
        .unwrap();
    registry
        .set_thread_titles(ThreadTitleConfig::new(reference))
        .unwrap();
    registry
        .register_agent(AgentDefinition::new("chat", "1", model(&base)))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry)
        .await
        .unwrap();

    // An interface titled the thread with the start of the first message.
    let placeholder = runtime
        .create_thread(Some("the login test fails on…".into()), None)
        .await
        .unwrap()
        .id;
    say(
        &runtime,
        &placeholder,
        "p1",
        "the login test fails on CI about one run in five",
    )
    .await;
    tokio::time::timeout(Duration::from_secs(20), async {
        while title_of(&runtime, &placeholder).await != "Fix the flaky login test" {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("title was not generated");
    say(&runtime, &placeholder, "p2", "also check the retry logic").await;

    // A person chose this title; it stays.
    let named = runtime
        .create_thread(Some("Release checklist".into()), None)
        .await
        .unwrap()
        .id;
    say(&runtime, &named, "n1", "what is left before the release?").await;
    // An untitled thread is titled too.
    let untitled = runtime.create_thread(None, None).await.unwrap().id;
    say(&runtime, &untitled, "u1", "the login test is flaky").await;
    tokio::time::timeout(Duration::from_secs(20), async {
        while title_of(&runtime, &untitled).await.is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("untitled thread was not titled");

    assert_eq!(title_of(&runtime, &named).await, "Release checklist");
    // One title job each for the placeholder and the untitled thread; none for the named one,
    // and the second turn of the placeholder thread did not ask again.
    assert_eq!(*titles.lock().unwrap(), 2);
    // Internal title threads stay hidden.
    let threads = runtime.list_threads().await.unwrap();
    assert!(
        threads
            .iter()
            .all(|thread| !thread.id.starts_with("obsjob:"))
    );
    server.abort();
}
