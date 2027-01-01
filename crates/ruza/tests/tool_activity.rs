//! Tool activity is kept in thread history so later runs know what earlier runs looked at.

use ruza::{
    AgentDefinition, AgentModel, Registry, RunStatus, Runtime, ScriptedTurn, StartRun, Target,
    TargetKind,
};
use serde_json::json;
use std::time::Duration;

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct Query {
    name: String,
}

async fn until(runtime: &Runtime, id: &ruza::RunId, wanted: RunStatus) {
    for _ in 0..5000 {
        let run = runtime.get_run(id).await.unwrap();
        if run.status == wanted {
            return;
        }
        assert_ne!(run.status, RunStatus::Failed, "{:?}", run.error);
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    panic!("run {id} did not reach {wanted:?}");
}

#[tokio::test]
async fn completed_runs_store_a_bounded_tool_summary_before_the_reply() {
    let mut registry = Registry::new();
    registry
        .register_tool::<Query, String, _>("lookup", "1", false, |_, input| {
            Ok(format!("found {}: {}", input.name, "x".repeat(5000)))
        })
        .unwrap();
    let model = AgentModel::Scripted {
        turns: vec![
            ScriptedTurn::tool_call("c1", "lookup", json!({"name": "alpha"})),
            ScriptedTurn::text("Alpha is found."),
        ],
    };
    registry
        .register_agent(
            AgentDefinition::new("agent", "1", model)
                .with_tools(["lookup"])
                .with_max_steps(4),
        )
        .unwrap();
    let plain = AgentModel::Scripted {
        turns: vec![ScriptedTurn::text("No tools needed.")],
    };
    registry
        .register_agent(AgentDefinition::new("plain", "1", plain))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "r1",
            &thread.id,
            Target::new(TargetKind::Agent, "agent"),
            json!("find alpha"),
        ))
        .await
        .unwrap();
    until(&runtime, &run.id, RunStatus::Success).await;
    let second = runtime
        .start(StartRun::new(
            "r2",
            &thread.id,
            Target::new(TargetKind::Agent, "plain"),
            json!("thanks"),
        ))
        .await
        .unwrap();
    until(&runtime, &second.id, RunStatus::Success).await;

    let messages = runtime.messages(&thread.id).await.unwrap();
    let roles: Vec<&str> = messages.iter().map(|m| m.role.as_str()).collect();
    assert_eq!(roles, ["user", "tool", "assistant", "user", "assistant"]);
    let summary = messages[1].content.as_str().unwrap();
    assert!(
        summary.contains("1. lookup {\"name\":\"alpha\"} -> done"),
        "{summary}"
    );
    assert!(summary.contains("found alpha: xxx"));
    assert!(summary.chars().count() < 3_000, "outputs are truncated");
    assert_eq!(messages[1].run_id, run.id);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

/// A runtime with tools that succeed, need approval, and break after they started.
async fn unfinished(turns: Vec<ScriptedTurn>) -> (tempfile::TempDir, Runtime, ruza::Run) {
    let mut registry = Registry::new();
    registry
        .register_tool::<Query, String, _>("lookup", "1", false, |_, input| {
            Ok(format!("found {}: {}", input.name, "x".repeat(5000)))
        })
        .unwrap();
    registry
        .register_tool::<Query, String, _>("write", "1", true, |_, _| Ok("written".into()))
        .unwrap();
    registry
        .register_tool::<Query, String, _>("send", "1", false, |_, _| {
            Err(ruza::Error::Internal("connection lost".into()))
        })
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new("agent", "1", AgentModel::Scripted { turns })
                .with_tools(["lookup", "write", "send"])
                .with_max_steps(200),
        )
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "r1",
            &thread.id,
            Target::new(TargetKind::Agent, "agent"),
            json!("do it"),
        ))
        .await
        .unwrap();
    (dir, runtime, run)
}

/// A queued run is `Waiting` too, so this looks for the approval itself.
async fn until_asked(runtime: &Runtime, id: &ruza::RunId) {
    for _ in 0..10_000 {
        let run = runtime.get_run(id).await.unwrap();
        if !run.pending_approvals.is_empty() {
            return;
        }
        assert_ne!(run.status, RunStatus::Failed, "{:?}", run.error);
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    panic!("run {id} did not ask for approval");
}

async fn note(runtime: &Runtime, run: &ruza::Run) -> String {
    let messages = runtime.messages(&run.thread_id).await.unwrap();
    let roles: Vec<&str> = messages.iter().map(|m| m.role.as_str()).collect();
    assert_eq!(roles, ["user", "tool"]);
    messages[1].content.as_str().unwrap().to_owned()
}

#[tokio::test]
async fn a_canceled_run_leaves_a_note_of_what_ran_and_what_did_not() {
    let (_dir, runtime, run) = unfinished(vec![
        ScriptedTurn::tool_call("c1", "lookup", json!({"name": "alpha"})),
        ScriptedTurn::tool_call("c2", "write", json!({"name": "beta"})),
    ])
    .await;
    until_asked(&runtime, &run.id).await;
    runtime.cancel(&run.id).await.unwrap();
    until(&runtime, &run.id, RunStatus::Canceled).await;
    let note = note(&runtime, &run).await;
    assert!(
        note.starts_with("The previous request was canceled"),
        "{note}"
    );
    assert!(
        note.contains("1. lookup {\"name\":\"alpha\"} -> done\nfound alpha"),
        "{note}"
    );
    assert!(
        note.contains("2. write {\"name\":\"beta\"} -> not run"),
        "{note}"
    );
    // Canceling again changes nothing.
    runtime.cancel(&run.id).await.unwrap();
    assert_eq!(runtime.messages(&run.thread_id).await.unwrap().len(), 2);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn a_run_ended_by_a_resolution_leaves_a_note_with_the_recorded_error() {
    let (_dir, runtime, run) = unfinished(vec![
        ScriptedTurn::tool_call("c1", "lookup", json!({"name": "alpha"})),
        ScriptedTurn::tool_call("c2", "send", json!({"name": "beta"})),
    ])
    .await;
    until(&runtime, &run.id, RunStatus::OutcomeUnknown).await;
    let messages = runtime.messages(&run.thread_id).await.unwrap();
    assert_eq!(messages.len(), 1, "the run has not ended yet");
    let call = runtime.get_run(&run.id).await.unwrap().unknown_calls[0].clone();
    runtime
        .resolve(
            &run.id,
            &call.call_id,
            ruza::Resolution::Failed {
                error: ruza::ErrorBody {
                    code: ruza::ErrorCode::ToolFailure,
                    message: "never reached the API".into(),
                },
            },
        )
        .await
        .unwrap();
    for _ in 0..5000 {
        if runtime.get_run(&run.id).await.unwrap().status == RunStatus::Failed {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let note = note(&runtime, &run).await;
    assert!(
        note.starts_with("The previous request ended with an error"),
        "{note}"
    );
    assert!(
        note.contains("2. send {\"name\":\"beta\"} -> failed"),
        "{note}"
    );
    assert!(note.contains("never reached the API"), "{note}");
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn a_long_run_lists_its_latest_calls_within_the_limit() {
    let mut turns: Vec<_> = (0..120)
        .map(|i| {
            ScriptedTurn::tool_call(format!("c{i}"), "lookup", json!({"name": format!("n{i}")}))
        })
        .collect();
    turns.push(ScriptedTurn::tool_call(
        "last",
        "write",
        json!({"name": "end"}),
    ));
    let (_dir, runtime, run) = unfinished(turns).await;
    until_asked(&runtime, &run.id).await;
    runtime.cancel(&run.id).await.unwrap();
    until(&runtime, &run.id, RunStatus::Canceled).await;
    let note = note(&runtime, &run).await;
    assert!(note.contains("(21 earlier tool calls omitted)"), "{note}");
    assert!(!note.contains("\n21. lookup"));
    for index in 22..=120 {
        assert!(
            note.contains(&format!("\n{index}. lookup")),
            "{index}: {note}"
        );
    }
    assert!(
        note.contains("121. write {\"name\":\"end\"} -> not run"),
        "{note}"
    );
    assert!(note.chars().count() < 12_500, "{}", note.chars().count());
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

/// Calls `lookup` once per request of the user, and then answers.
async fn respond(
    axum::extract::State(seen): axum::extract::State<
        std::sync::Arc<std::sync::Mutex<Vec<serde_json::Value>>>,
    >,
    axum::Json(body): axum::Json<serde_json::Value>,
) -> impl axum::response::IntoResponse {
    let messages = body["messages"].as_array().unwrap();
    let answered = messages.last().unwrap()["content"]
        .to_string()
        .contains("tool_result");
    let (block, delta, stop) = if answered {
        (
            json!({"type":"text","text":""}),
            json!({"type":"text_delta","text":"found"}),
            "end_turn",
        )
    } else {
        (
            json!({"type":"tool_use","id":format!("call{}", messages.len()),"name":"lookup","input":{}}),
            json!({"type":"input_json_delta","partial_json":"{\"name\":\"alpha\"}"}),
            "tool_use",
        )
    };
    seen.lock().unwrap().push(body);
    let reply: String = [
        json!({"type":"message_start","message":{"id":"m","type":"message","role":"assistant","model":"fixture","content":[],"usage":{"input_tokens":5,"output_tokens":0}}}),
        json!({"type":"content_block_start","index":0,"content_block":block}),
        json!({"type":"content_block_delta","index":0,"delta":delta}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":stop},"usage":{"output_tokens":1}}),
        json!({"type":"message_stop"}),
    ]
    .iter()
    .map(|event| format!("data: {event}\n\n"))
    .collect();
    ([("content-type", "text/event-stream")], reply)
}

#[tokio::test]
async fn a_model_sees_the_calls_of_earlier_runs_as_calls_and_not_as_its_own_words() {
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let router = axum::Router::new()
        .route("/v1/messages", axum::routing::post(respond))
        .with_state(seen.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let model = rig_core::providers::anthropic::AnthropicConfig::new("fixture-key")
        .with_base_url(base)
        .client()
        .completion("fixture");
    let model = AgentModel::instance("fixture", ruza::LanguageModel::from_rig(model));
    let mut registry = Registry::new();
    registry
        .register_tool::<Query, String, _>("lookup", "1", false, |_, input| {
            Ok(format!("found {}", input.name))
        })
        .unwrap();
    registry
        .register_agent(AgentDefinition::new("agent", "1", model.clone()).with_tools(["lookup"]))
        .unwrap();
    registry
        .register_agent(AgentDefinition::new("plain", "1", model))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    for (index, text) in ["first", "second"].into_iter().enumerate() {
        let target = Target::new(TargetKind::Agent, "agent");
        let request = StartRun::new(format!("r{index}"), &thread.id, target, json!(text));
        let run = runtime.start(request).await.unwrap();
        until(&runtime, &run.id, RunStatus::Success).await;
    }
    let requests = std::mem::take(&mut *seen.lock().unwrap());
    assert_eq!(requests.len(), 4);
    let kinds: Vec<String> = requests[2]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|it| format!("{} {}", it["role"], it["content"][0]["type"]).replace('"', ""))
        .collect();
    assert_eq!(
        kinds,
        [
            "user text",
            "assistant tool_use",
            "user tool_result",
            "assistant text",
            "user text",
        ]
    );
    let messages = requests[2]["messages"].to_string();
    assert!(messages.contains(r#"{"name":"alpha"}"#), "{messages}");
    assert!(messages.contains("found alpha"), "{messages}");
    assert!(!messages.contains("Tools I used"), "{messages}");

    // Providers refuse calls in a request that offers no tools.
    let target = Target::new(TargetKind::Agent, "plain");
    let request = StartRun::new("r3", &thread.id, target, json!("third"));
    runtime.start(request).await.unwrap();
    for _ in 0..5000 {
        if !seen.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let messages = seen.lock().unwrap()[0]["messages"].to_string();
    assert!(messages.contains("Tools I used"), "{messages}");
    assert!(!messages.contains("tool_use"), "{messages}");
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}
