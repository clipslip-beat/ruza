//! A model that calls a tool it does not have, or with arguments that do not fit, gets the reason
//! back and can correct itself; its mistake neither fails the run nor reaches a tool or a person.

use axum::{Json, Router, extract::State, routing::post};
use ruza::processors::{OutputStepDecision, ProcessorRef};
use ruza::{
    AgentDefinition, AgentModel, DefinitionKind, DefinitionRef, EventKind, ModelRouterConfig,
    Registry, Run, RunStatus, Runtime, ScriptedTurn, StartRun, Target, TargetKind,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

#[derive(Serialize, Deserialize, JsonSchema)]
struct Order {
    quantity: u32,
}

struct Outcome {
    run: Run,
    /// Payloads of the events about calls that could not be used.
    invalid: Vec<Value>,
    executed: usize,
}

/// Runs an agent that may use `order`, `guarded` (needs approval) and the agent `helper`.
async fn run(model: AgentModel) -> Outcome {
    run_agent(model, false).await
}

/// As `run`; if `reviewed`, a processor accepts each reply before it takes effect.
async fn run_agent(model: AgentModel, reviewed: bool) -> Outcome {
    let executed = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    for (id, approval) in [("order", false), ("guarded", true)] {
        let executed = executed.clone();
        registry
            .register_tool::<Order, Order, _>(id, "1", approval, move |_, order| {
                executed.fetch_add(1, Ordering::SeqCst);
                Ok(order)
            })
            .unwrap();
    }
    registry
        .register_agent(AgentDefinition::new(
            "helper",
            "1",
            AgentModel::Scripted {
                turns: vec![ScriptedTurn::text("helped")],
            },
        ))
        .unwrap();
    let helper = registry
        .local_delegate_binding(
            "helper",
            &DefinitionRef {
                kind: DefinitionKind::Agent,
                id: "helper".into(),
                version: "1".into(),
            },
        )
        .unwrap();
    registry
        .processors_mut()
        .register_output_step("review", "1", json!({}), |_, _, _| async {
            Ok(OutputStepDecision::Accept)
        })
        .unwrap();
    let review = ProcessorRef::new("review", "1", json!({}));
    registry
        .register_agent(
            AgentDefinition::new("agent", "1", model)
                .with_tools(["order", "guarded"])
                .with_delegates(vec![helper])
                .with_max_steps(4)
                .with_output_processors(reviewed.then_some(review).into_iter().collect()),
        )
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .generate_agent(StartRun::new(
            "request",
            &thread.id,
            Target::new(TargetKind::Agent, "agent"),
            json!("order two"),
        ))
        .await
        .unwrap();
    let events = runtime.events(&run.id, 0, 1000).await.unwrap().events;
    let invalid = events
        .into_iter()
        .filter(|event| event.kind() == Some(EventKind::RuzaToolInvalid))
        .map(|event| event.payload)
        .collect();
    Outcome {
        run,
        invalid,
        executed: executed.load(Ordering::SeqCst),
    }
}

/// Calls `tool` with `wrong`, then with `right`, then answers.
fn corrects_itself(tool: &str, wrong: Value, right: Value) -> AgentModel {
    AgentModel::Scripted {
        turns: vec![
            ScriptedTurn::tool_call("first", tool, wrong),
            ScriptedTurn::tool_call("second", tool, right),
            ScriptedTurn::text("done"),
        ],
    }
}

#[tokio::test]
async fn wrong_arguments_go_back_to_the_model() {
    let model = corrects_itself(
        "order",
        json!({"quantity": "private-value"}),
        json!({"quantity": 2}),
    );
    let outcome = run(model).await;
    assert_eq!(outcome.run.status, RunStatus::Success, "{:?}", outcome.run);
    assert_eq!(outcome.executed, 1);
    let [event] = &outcome.invalid[..] else {
        panic!("one call was wrong: {:?}", outcome.invalid);
    };
    assert_eq!(event["tool_id"], "order");
    let reason = event["reason"].as_str().unwrap();
    assert!(reason.contains("/quantity") && reason.contains("integer"));
    assert!(!reason.contains("private-value"), "{reason}");
}

#[tokio::test]
async fn nobody_is_asked_to_approve_arguments_that_cannot_work() {
    let model = corrects_itself("guarded", json!({}), json!({"quantity": 2}));
    let outcome = run(model).await;
    assert_eq!(outcome.run.status, RunStatus::Suspended);
    assert_eq!(outcome.run.pending_approvals.len(), 1);
    assert_eq!(
        outcome.run.pending_approvals[0].input,
        json!({"quantity": 2})
    );
    assert_eq!(outcome.executed, 0);
}

#[tokio::test]
async fn a_task_that_cannot_be_delegated_goes_back_to_the_model() {
    for wrong in [
        json!({"input": "x".repeat(16 * 1024 + 1)}),
        json!({"task": "help"}),
        json!({"input": ""}),
    ] {
        let model = corrects_itself("delegate_helper", wrong, json!({"input": "help"}));
        let outcome = run(model).await;
        assert_eq!(outcome.run.status, RunStatus::Success, "{:?}", outcome.run);
        assert_eq!(outcome.invalid.len(), 1);
    }
}

#[tokio::test]
async fn a_model_that_never_learns_is_stopped_by_the_step_limit() {
    for tool in ["order", "refund"] {
        let turns = (0..10)
            .map(|index| ScriptedTurn::tool_call(format!("call-{index}"), tool, json!({})))
            .collect();
        let outcome = run(AgentModel::Scripted { turns }).await;
        assert_eq!(outcome.run.status, RunStatus::Failed);
        assert_eq!(outcome.executed, 0);
        assert!(outcome.invalid.len() <= 4, "{}", outcome.invalid.len());
    }
}

type Requests = Arc<Mutex<Vec<Value>>>;
/// The ID, tool, and quantity of a call.
type Call = (&'static str, &'static str, Value);

/// Answers the first request with `calls`, later ones with text.
async fn respond(
    State((requests, calls)): State<(Requests, [Call; 2])>,
    Json(request): Json<Value>,
) -> impl axum::response::IntoResponse {
    let mut requests = requests.lock().unwrap();
    requests.push(request);
    let mut events = vec![
        json!({"type":"message_start","message":{"id":"m","type":"message","role":"assistant","model":"claude-fixture","content":[],"usage":{"input_tokens":1,"output_tokens":0}}}),
    ];
    let reason = if requests.len() == 1 {
        for (index, (id, name, quantity)) in calls.into_iter().enumerate() {
            let arguments = json!({"quantity": quantity}).to_string();
            events.extend([
                json!({"type":"content_block_start","index":index,"content_block":{"type":"tool_use","id":id,"name":name,"input":{}}}),
                json!({"type":"content_block_delta","index":index,"delta":{"type":"input_json_delta","partial_json":arguments}}),
                json!({"type":"content_block_stop","index":index}),
            ]);
        }
        "tool_use"
    } else {
        events.extend([
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"done"}}),
            json!({"type":"content_block_stop","index":0}),
        ]);
        "end_turn"
    };
    events.extend([
        json!({"type":"message_delta","delta":{"stop_reason":reason},"usage":{"output_tokens":1}}),
        json!({"type":"message_stop"}),
    ]);
    let body: String = events
        .iter()
        .map(|event| {
            format!(
                "event: {}\ndata: {event}\n\n",
                event["type"].as_str().unwrap()
            )
        })
        .collect();
    ([("content-type", "text/event-stream")], body)
}

/// Runs an agent whose model starts with `calls`; also returns the results it read, by call ID.
async fn run_over_http(calls: [Call; 2], reviewed: bool) -> (Outcome, BTreeMap<String, String>) {
    let requests = Requests::default();
    let router = Router::new()
        .route("/v1/messages", post(respond))
        .with_state((requests.clone(), calls));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let model = AgentModel::Router(
        ModelRouterConfig::new("anthropic/claude-fixture")
            .with_api_key("fixture-key")
            .with_base_url(&base),
    );
    let outcome = run_agent(model, reviewed).await;
    server.abort();
    assert_eq!(outcome.run.status, RunStatus::Success, "{:?}", outcome.run);
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    let results = requests[1]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .filter(|block| block["type"] == "tool_result")
        .map(|result| {
            let id = result["tool_use_id"].as_str().unwrap().to_owned();
            (id, result["content"].to_string())
        })
        .collect();
    (outcome, results)
}

#[tokio::test]
async fn the_rest_of_the_turn_runs_and_the_model_reads_what_was_wrong() {
    let calls = [
        ("wrong", "order", json!("two")),
        ("right", "order", json!(2)),
    ];
    let (outcome, results) = run_over_http(calls, false).await;
    assert_eq!(outcome.executed, 1);
    assert_eq!(results.len(), 2, "{results:?}");
    let wrong = &results["wrong"];
    assert!(
        wrong.contains("/quantity") && wrong.contains("integer"),
        "{wrong}"
    );
    assert!(!results["right"].contains("integer"), "{results:?}");
}

#[tokio::test]
async fn a_call_to_a_tool_that_does_not_exist_goes_back_and_nothing_of_that_reply_runs() {
    let wrong = ("wrong", "refund", json!(1));
    let right = ("right", "order", json!(2));
    for (calls, reviewed) in [
        ([wrong.clone(), right.clone()], false),
        ([right.clone(), wrong.clone()], false),
        ([right, wrong], true),
    ] {
        let (outcome, results) = run_over_http(calls, reviewed).await;
        assert_eq!(outcome.executed, 0);
        assert_eq!(results.len(), 2, "{results:?}");
        assert!(results["wrong"].contains("no tool `refund`"), "{results:?}");
        assert!(!results["right"].contains("refund"), "{results:?}");
        let [event] = &outcome.invalid[..] else {
            panic!("one call was wrong: {:?}", outcome.invalid);
        };
        assert_eq!(event["tool_id"], "refund");
        assert_eq!(event["tool_call_id"], "wrong");
    }
}
