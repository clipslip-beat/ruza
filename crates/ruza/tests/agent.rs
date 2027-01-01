#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::ScriptedTurn;
use ruza::{
    AgentDefinition, AgentModel, Registry, RunStatus, Runtime, StartRun, Target, TargetKind,
};
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

#[derive(Clone, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
struct Input {
    value: String,
}
fn turn(content: Vec<ScriptedTurn>) -> ScriptedTurn {
    content.into_iter().collect::<ScriptedTurn>()
}
fn call(id: &str, name: &str) -> ScriptedTurn {
    ScriptedTurn::tool_call(id, name.to_string(), json!({"value":"hello"}))
}
fn registry(first: Arc<AtomicUsize>, second: Arc<AtomicUsize>) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<Input, Input, _>("first", "1", false, move |_, value| {
            first.fetch_add(1, Ordering::SeqCst);
            Ok(value)
        })
        .unwrap();
    registry
        .register_tool::<Input, Input, _>("second", "1", true, move |_, value| {
            second.fetch_add(1, Ordering::SeqCst);
            Ok(value)
        })
        .unwrap();
    registry
        .register_agent(AgentDefinition {
            id: "agent".into(),
            version: "1".into(),
            model: AgentModel::Scripted {
                turns: vec![
                    turn(vec![call("same", "first")]),
                    turn(vec![call("same", "second")]),
                    turn(vec![ScriptedTurn::text("done")]),
                ],
            },
            instructions: "test".into(),
            tools: vec!["first".into(), "second".into()],
            delegates: Vec::new(),
            delegate_descriptions: Default::default(),
            max_steps: 3,
            model_settings: ruza::ModelSettings {
                max_output_tokens: 1024,
                timeout: ruza::ModelTimeoutSettings { step_ms: 120_000 },
                temperature: None,
                top_p: None,
                ..Default::default()
            },
            structured_output: None,
            ruza_max_output_retries: 0,
            max_processor_retries: 0,
            input_processors: vec![],
            output_processors: vec![],
            max_concurrent_tools: 8,
            tool_result_processors: vec![],
            llm_response_processors: vec![],
            context_budget: None,
            response_cache: None,
            fallback_models: Vec::new(),
            tool_search: None,
        })
        .unwrap();
    registry
}
async fn until(runtime: &Runtime, id: &ruza::RunId, wanted: RunStatus) -> ruza::Run {
    for _ in 0..5000 {
        let run = runtime.get_run(id).await.unwrap();
        if run.status == wanted {
            return run;
        }
        if run.status == RunStatus::Failed {
            panic!("{:?}", run.error);
        }
        tokio::task::yield_now().await;
    }
    panic!(
        "run did not reach target state: {:?}; events: {:?}",
        runtime.get_run(id).await.unwrap(),
        runtime.events(id, 0, 100).await.unwrap().events
    )
}
#[tokio::test]
async fn agent_approval_and_checkpoint_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("workspace.sqlite");
    let first = Arc::new(AtomicUsize::new(0));
    let second = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(&db, registry(first.clone(), second.clone()))
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun {
            request_id: "req".into(),
            thread_id: thread.id,
            target: Target {
                version: None,
                kind: TargetKind::Agent,
                id: "agent".into(),
            },
            input: json!("hello"),
            retrieval_refs: vec![],
            context_window: Default::default(),
            request_context: json!({}),
        })
        .await
        .unwrap();
    let waiting = until(&runtime, &run.id, RunStatus::Suspended).await;
    assert_eq!(first.load(Ordering::SeqCst), 1);
    assert_eq!(second.load(Ordering::SeqCst), 0);
    let approval = waiting.pending_approvals.into_iter().next().unwrap();
    // Wait for background tasks to release their runtime clones; dropping alone frees the workspace lock asynchronously.
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&db).await;
    let runtime = Runtime::open(&db, registry(first.clone(), second.clone()))
        .await
        .unwrap();
    runtime
        .approve_tool_call(&approval.run_id, &approval.call_id)
        .await
        .unwrap();
    runtime
        .approve_tool_call(&approval.run_id, &approval.call_id)
        .await
        .unwrap();
    let done = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(done.output, Some(json!("done")));
    assert_eq!(first.load(Ordering::SeqCst), 1);
    assert_eq!(second.load(Ordering::SeqCst), 1);
    let events = runtime.events(&run.id, 0, 100).await.unwrap();
    let ids: Vec<_> = events
        .events
        .iter()
        .filter(|event| event.event_type == "tool-call")
        .map(|event| event.payload["tool_call_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids.len(), 2);
    assert_ne!(ids[0], ids[1]);
}

#[tokio::test]
async fn duplicate_call_ids_in_one_turn_are_rejected_before_effects() {
    let dir = tempfile::tempdir().unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let effects = count.clone();
    let mut registry = Registry::new();
    registry
        .register_tool::<Input, Input, _>("first", "1", false, move |_, value| {
            effects.fetch_add(1, Ordering::SeqCst);
            Ok(value)
        })
        .unwrap();
    registry
        .register_agent(AgentDefinition {
            id: "duplicate".into(),
            version: "1".into(),
            model: AgentModel::Scripted {
                turns: vec![turn(vec![
                    call("duplicate", "first"),
                    call("duplicate", "first"),
                ])],
            },
            instructions: String::new(),
            tools: vec!["first".into()],
            delegates: Vec::new(),
            delegate_descriptions: Default::default(),
            max_steps: 2,
            model_settings: ruza::ModelSettings {
                max_output_tokens: 1024,
                timeout: ruza::ModelTimeoutSettings { step_ms: 120_000 },
                temperature: None,
                top_p: None,
                ..Default::default()
            },
            structured_output: None,
            ruza_max_output_retries: 0,
            max_processor_retries: 0,
            input_processors: vec![],
            output_processors: vec![],
            max_concurrent_tools: 8,
            tool_result_processors: vec![],
            llm_response_processors: vec![],
            context_budget: None,
            response_cache: None,
            fallback_models: Vec::new(),
            tool_search: None,
        })
        .unwrap();
    let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun {
            request_id: "duplicate".into(),
            thread_id: thread.id,
            target: Target {
                version: None,
                kind: TargetKind::Agent,
                id: "duplicate".into(),
            },
            input: json!("hello"),
            retrieval_refs: vec![],
            context_window: Default::default(),
            request_context: json!({}),
        })
        .await
        .unwrap();
    for _ in 0..5000 {
        let run = runtime.get_run(&run.id).await.unwrap();
        if run.status == RunStatus::Failed {
            assert_eq!(count.load(Ordering::SeqCst), 0);
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("duplicate call ID was not rejected");
}

#[tokio::test]
async fn a_call_to_an_unlisted_tool_never_runs_and_the_model_can_go_on() {
    let dir = tempfile::tempdir().unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let effects = count.clone();
    let mut registry = Registry::new();
    registry
        .register_tool::<Input, Input, _>("first", "1", false, |_, value| Ok(value))
        .unwrap();
    registry
        .register_tool::<Input, Input, _>("second", "1", false, move |_, value| {
            effects.fetch_add(1, Ordering::SeqCst);
            Ok(value)
        })
        .unwrap();
    registry
        .register_agent(AgentDefinition {
            id: "limited".into(),
            version: "1".into(),
            model: AgentModel::Scripted {
                turns: vec![
                    turn(vec![call("unauthorized", "second")]),
                    ScriptedTurn::text("sorry"),
                ],
            },
            instructions: String::new(),
            tools: vec!["first".into()],
            delegates: Vec::new(),
            delegate_descriptions: Default::default(),
            max_steps: 2,
            model_settings: ruza::ModelSettings {
                max_output_tokens: 1024,
                timeout: ruza::ModelTimeoutSettings { step_ms: 120_000 },
                temperature: None,
                top_p: None,
                ..Default::default()
            },
            structured_output: None,
            ruza_max_output_retries: 0,
            max_processor_retries: 0,
            input_processors: vec![],
            output_processors: vec![],
            max_concurrent_tools: 8,
            tool_result_processors: vec![],
            llm_response_processors: vec![],
            context_budget: None,
            response_cache: None,
            fallback_models: Vec::new(),
            tool_search: None,
        })
        .unwrap();
    let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun {
            request_id: "limited".into(),
            thread_id: thread.id,
            target: Target {
                version: None,
                kind: TargetKind::Agent,
                id: "limited".into(),
            },
            input: json!("hello"),
            retrieval_refs: vec![],
            context_window: Default::default(),
            request_context: json!({}),
        })
        .await
        .unwrap();
    for _ in 0..5000 {
        let run = runtime.get_run(&run.id).await.unwrap();
        if run.status == RunStatus::Success {
            assert_eq!(run.output, Some(json!("sorry")));
            assert_eq!(count.load(Ordering::SeqCst), 0);
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("the run did not go on after the refused call");
}

#[derive(serde::Deserialize)]
struct StructuredResult {
    result: i64,
}
fn output_turn(id: &str, args: serde_json::Value) -> ScriptedTurn {
    ScriptedTurn::tool_call(id, "ruza_final", args)
}
async fn run_structured(
    turns: Vec<ScriptedTurn>,
    retries: usize,
) -> (tempfile::TempDir, Runtime, ruza::RunId) {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    let mut agent = AgentDefinition::new("structured", "1", AgentModel::Scripted { turns });
    agent.max_steps = 3;
    agent.structured_output = Some(ruza::StructuredOutput {
        schema: json!({"type":"object","properties":{"result":{"type":"integer"}},"required":["result"],"additionalProperties":false}),
        strict: false,
    });
    agent.ruza_max_output_retries = retries;
    registry.register_agent(agent).unwrap();
    let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun {
            request_id: "structured".into(),
            thread_id: thread.id,
            target: Target {
                kind: TargetKind::Agent,
                id: "structured".into(),
                version: None,
            },
            input: json!("calculate"),
            retrieval_refs: vec![],
            context_window: Default::default(),
            request_context: json!({}),
        })
        .await
        .unwrap();
    (dir, runtime, run.id)
}
#[tokio::test]
async fn structured_output_retries_missing_field_then_returns_typed_json() {
    let (_dir, runtime, id) = run_structured(
        vec![
            output_turn("a", json!({})),
            output_turn("b", json!({"result":42})),
        ],
        1,
    )
    .await;
    let done = until(&runtime, &id, RunStatus::Success).await;
    let result: StructuredResult = serde_json::from_value(done.output.unwrap()).unwrap();
    assert_eq!(result.result, 42);
    let events = runtime.events(&id, 0, 100).await.unwrap();
    assert_eq!(
        events
            .events
            .iter()
            .filter(|e| e.event_type == "step-finish")
            .count(),
        2
    );
}
#[tokio::test]
async fn structured_output_rejects_invalid_type_and_exhausted_retry() {
    for turns in [
        vec![output_turn("a", json!({"result":"wrong"}))],
        vec![output_turn("a", json!({})), output_turn("b", json!({}))],
    ] {
        let (_dir, runtime, id) = run_structured(turns, 1).await;
        for _ in 0..5000 {
            let run = runtime.get_run(&id).await.unwrap();
            if run.status == RunStatus::Failed {
                assert!(run.output.is_none());
                break;
            }
            if run.status == RunStatus::Success {
                panic!("invalid output should not succeed");
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(
            runtime.get_run(&id).await.unwrap().status,
            RunStatus::Failed
        );
    }
}
