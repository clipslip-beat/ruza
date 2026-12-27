//! An agent with a token budget elides older tool output from the requests it sends, keeps the
//! latest output intact, records what it did in the step-start events, and leaves the durable tool
//! ledger untouched.

use axum::{Json, Router, extract::State, routing::post};
use ruza::{
    AgentDefinition, AgentModel, ContextBudget, LanguageModel, Registry, RunStatus, Runtime,
    StartRun, Target, TargetKind,
};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

const TOOL_CALLS: usize = 6;
const OUTPUT_WORDS: usize = 1_500;

fn sse(events: Vec<Value>) -> String {
    events
        .into_iter()
        .map(|event| format!("data: {event}\n\n"))
        .collect()
}

/// Answers the first requests with one `read_chunk` call each, then with a final text reply.
fn reply(index: usize, input_tokens: u64) -> String {
    let mut events = vec![
        json!({"type":"message_start","message":{"id":format!("m{index}"),"type":"message","role":"assistant","model":"fixture","content":[],"usage":{"input_tokens":input_tokens,"output_tokens":0}}}),
    ];
    if index < TOOL_CALLS {
        events.extend([
            json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":format!("call-{index}"),"name":"read_chunk","input":{}}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":json!({"part":index}).to_string()}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":1}}),
        ]);
    } else {
        events.extend([
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"done"}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":1}}),
        ]);
    }
    events.push(json!({"type":"message_stop"}));
    sse(events)
}

struct Fixture {
    base: String,
    requests: Arc<Mutex<Vec<Value>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Fixture {
    async fn start() -> Self {
        async fn respond(
            State(requests): State<Arc<Mutex<Vec<Value>>>>,
            Json(body): Json<Value>,
        ) -> impl axum::response::IntoResponse {
            let mut requests = requests.lock().unwrap();
            let index = requests.len();
            // Report roughly what the request holds so the SDK can calibrate its estimate.
            let input_tokens = (body.to_string().len() / 4) as u64;
            requests.push(body);
            (
                [("content-type", "text/event-stream")],
                reply(index, input_tokens),
            )
        }
        let requests = Arc::new(Mutex::new(Vec::new()));
        let router = Router::new()
            .route("/v1/messages", post(respond))
            .with_state(requests.clone());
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

fn model(base: &str) -> AgentModel {
    let model = rig_core::providers::anthropic::AnthropicConfig::new("fixture-key")
        .with_base_url(base)
        .client()
        .completion("fixture");
    AgentModel::instance("context-fixture", LanguageModel::from_rig(model))
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct ChunkInput {
    part: usize,
}

fn chunk(part: usize) -> String {
    (0..OUTPUT_WORDS)
        .map(|word| format!("part{part}-word{word} "))
        .collect()
}

fn tool_results(request: &Value) -> Vec<String> {
    request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|message| message["content"].as_array().cloned().unwrap_or_default())
        .filter(|block| block["type"] == "tool_result")
        .map(|block| match &block["content"] {
            Value::String(text) => text.clone(),
            Value::Array(parts) => parts
                .iter()
                .filter_map(|part| part["text"].as_str())
                .collect::<Vec<_>>()
                .join(""),
            other => other.to_string(),
        })
        .collect()
}

#[tokio::test]
async fn older_tool_output_is_elided_from_requests_but_kept_in_the_ledger() {
    let fixture = Fixture::start().await;
    let mut registry = Registry::new();
    registry
        .register_tool::<ChunkInput, Value, _>("read_chunk", "1", false, |_, input| {
            Ok(Value::String(chunk(input.part)))
        })
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new("reader", "1", model(&fixture.base))
                .with_tools(["read_chunk"])
                .with_max_steps(TOOL_CALLS + 2)
                .with_context_budget(ContextBudget::new(16_000).with_thresholds(70, 40)),
        )
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "context-budget",
            thread.id,
            Target::new(TargetKind::Agent, "reader"),
            json!("read every chunk"),
        ))
        .await
        .unwrap();
    let done = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let run = runtime.get_run(&run.id).await.unwrap();
            if !matches!(run.status, RunStatus::Waiting | RunStatus::Running) {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("run did not settle");
    assert_eq!(done.status, RunStatus::Success, "{done:?}");

    let requests = fixture.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), TOOL_CALLS + 1);
    let last = tool_results(requests.last().unwrap());
    assert_eq!(last.len(), TOOL_CALLS, "every call keeps its paired result");
    let elided = last
        .iter()
        .filter(|text| text.contains("was removed to fit the context window"))
        .count();
    assert!(elided >= 1, "older output should be elided: {last:?}");
    assert!(
        last.last().unwrap().contains(&chunk(TOOL_CALLS - 1)),
        "the newest result stays intact"
    );
    // Elision is monotonic: once a result is elided in one request it stays elided in later ones.
    let mut previously_elided = 0;
    for request in &requests {
        let results = tool_results(request);
        let now = results
            .iter()
            .take_while(|text| text.contains("was removed to fit the context window"))
            .count();
        assert!(now >= previously_elided);
        previously_elided = now;
    }

    // Step-start events report the estimate and what was elided.
    let events = runtime.events(&run.id, 0, 1_000).await.unwrap();
    let reports: Vec<&Value> = events
        .events
        .iter()
        .filter(|event| event.event_type == "step-start")
        .filter_map(|event| event.payload.get("context"))
        .collect();
    assert_eq!(reports.len(), TOOL_CALLS + 1);
    assert!(
        reports
            .iter()
            .all(|report| report["max_input_tokens"] == 16_000)
    );
    assert!(
        reports
            .iter()
            .any(|report| report["elided_tool_results"].as_u64().unwrap() > 0)
    );
    assert!(
        reports
            .iter()
            .all(|report| { report["estimated_input_tokens"].as_u64().unwrap() <= 16_000 })
    );

    // The durable event log keeps every full output; only the requests were trimmed.
    let results: Vec<&Value> = events
        .events
        .iter()
        .filter(|event| event.event_type == "tool-result")
        .map(|event| &event.payload["result"])
        .collect();
    assert_eq!(results.len(), TOOL_CALLS);
    for (index, result) in results.iter().enumerate() {
        assert_eq!(*result, &Value::String(chunk(index)));
    }
}
