//! Tool authoring metadata, private context validation and frozen version boundaries.
#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::{
    AgentDefinition, AgentModel, Error, EventKind, Registry, RunStatus, Runtime, ScriptedTurn,
    StartRun, Target, TargetKind, ToolDefinition, Workflow, WorkflowNode,
};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

fn definition(approval: bool) -> ToolDefinition {
    ToolDefinition {
        id: "capture".into(),
        version: "1".into(),
        description: "record validated input".into(),
        title: Some("record input".into()),
        request_context_schema: Some(json!({
            "type":"object",
            "required":["tenant"],
            "properties":{"tenant":{"type":"string"}},
            "additionalProperties":false
        })),
        input_schema: json!({"type":"object"}),
        output_schema: json!({"type":"object"}),
        require_approval: approval,
        read_only: false,
        strict: false,
    }
}

fn registry(count: Arc<AtomicUsize>, approval: bool) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool_with_definition::<Value, Value, _>(
            definition(approval),
            move |context, input| {
                assert_eq!(context.request_context()["tenant"], "private-tenant-value");
                count.fetch_add(1, Ordering::SeqCst);
                Ok(input)
            },
        )
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "flow",
            "1",
            WorkflowNode::tool("capture", "capture"),
        ))
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "agent",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("wire", "capture", json!({"input":"value"})),
                        ScriptedTurn::text("done"),
                    ],
                },
            )
            .with_tools(["capture"]),
        )
        .unwrap();
    registry
}

async fn until(runtime: &Runtime, id: &ruza::RunId, expected: RunStatus) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == expected {
                return run;
            }
            assert_ne!(run.status, RunStatus::OutcomeUnknown);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap()
}

#[test]
fn old_tool_metadata_roundtrips_without_new_fields() {
    let prior = json!({
        "id":"old","version":"1","description":"",
        "input_schema":{},"output_schema":{},"require_approval":false
    });
    let value: ToolDefinition = serde_json::from_value(prior.clone()).unwrap();
    assert!(value.title.is_none());
    assert!(value.request_context_schema.is_none());
    assert_eq!(serde_json::to_value(value).unwrap(), prior);
}

#[test]
fn catalog_exposes_author_schema_and_rejects_external_references() {
    let registry = registry(Arc::default(), false);
    let catalog = registry.catalog();
    let tool = &catalog.tools[0];
    assert_eq!(tool.title.as_deref(), Some("record input"));
    assert_eq!(
        tool.request_context_schema,
        definition(false).request_context_schema
    );
    assert!(
        !serde_json::to_string(&catalog)
            .unwrap()
            .contains("private-tenant-value")
    );
    for schema in [
        json!({"type":"invalid-private-schema-marker"}),
        json!({"$ref":"https://invalid.example/private-schema-marker"}),
    ] {
        let mut definition = definition(false);
        definition.request_context_schema = Some(schema);
        let mut registry = Registry::new();
        let error = registry
            .register_dynamic_tool(definition, |_, value| async move { Ok(value) })
            .unwrap_err();
        assert!(!error.to_string().contains("private-schema-marker"));
        assert!(registry.catalog().tools.is_empty());
    }
}

#[tokio::test]
async fn invalid_private_context_fails_before_effect_in_agent_and_workflow() {
    let dir = tempfile::tempdir().unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(
        dir.path().join("invalid.sqlite"),
        registry(count.clone(), false),
    )
    .await
    .unwrap();
    for (kind, id) in [(TargetKind::Agent, "agent"), (TargetKind::Workflow, "flow")] {
        let thread = runtime.create_thread(None, None).await.unwrap();
        let input = if kind == TargetKind::Agent {
            json!("hello")
        } else {
            json!({})
        };
        let request = StartRun::new(id, &thread.id, Target::new(kind, id), input)
            .with_request_context(json!({"tenant":["private-invalid-value"]}));
        let run = runtime.start(request).await.unwrap();
        let run = until(&runtime, &run.id, RunStatus::Failed).await;
        assert_eq!(count.load(Ordering::SeqCst), 0);
        let public = serde_json::to_string(&json!({
            "run":run,
            "events":runtime.events(&run.id, 0, 100).await.unwrap()
        }))
        .unwrap();
        assert!(!public.contains("private-invalid-value"));
    }
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn approved_context_and_metadata_survive_cold_reopen_and_cannot_drift() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frozen.sqlite");
    let count = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(&path, registry(count.clone(), true))
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(
            StartRun::new(
                "approval",
                &thread.id,
                Target::new(TargetKind::Workflow, "flow"),
                json!({}),
            )
            .with_request_context(json!({"tenant":"private-tenant-value"})),
        )
        .await
        .unwrap();
    let waiting = until(&runtime, &run.id, RunStatus::Suspended).await;
    let approval = waiting.pending_approvals[0].clone();
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;
    let runtime = Runtime::open(&path, registry(count.clone(), true))
        .await
        .unwrap();
    runtime
        .approve_tool_call(&run.id, &approval.call_id)
        .await
        .unwrap();
    until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(count.load(Ordering::SeqCst), 1);
    assert!(
        !serde_json::to_string(&runtime.events(&run.id, 0, 100).await.unwrap())
            .unwrap()
            .contains("private-tenant-value")
    );
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    for change_schema in [false, true] {
        let mut changed = definition(true);
        if change_schema {
            changed.request_context_schema = Some(json!({"type":"object"}));
        } else {
            changed.title = Some("different title".into());
        }
        let mut changed_registry = Registry::new();
        changed_registry
            .register_dynamic_tool(changed, |_, value| async move { Ok(value) })
            .unwrap();
        let result = Runtime::open(&path, changed_registry).await;
        assert!(matches!(result, Err(ruza::Error::Conflict(_))));
    }
}

/// Only a failure whose effects are known reaches the model and lets the run go on: one the tool
/// vouches for, or any error that a tool which changes nothing returns.
#[tokio::test]
async fn an_error_reaches_the_model_only_when_its_effects_are_known() {
    let vouched: fn() -> Error = || Error::tool_failure("no order 7");
    let lost: fn() -> Error = || Error::Internal("connection lost".into());
    let panics: fn() -> Error = || panic!("out of bounds");
    for (read_only, error, known) in [
        (false, vouched, Some(("tool_failure", "no order 7"))),
        (true, vouched, Some(("tool_failure", "no order 7"))),
        (false, lost, None),
        (true, lost, Some(("internal", "connection lost"))),
        (true, panics, None),
    ] {
        let mut registry = Registry::new();
        registry
            .register_tool::<Value, Value, _>("cancel_order", "1", false, move |_, _| Err(error()))
            .unwrap();
        registry
            .set_tool_read_only("cancel_order", "1", read_only)
            .unwrap();
        registry
            .register_agent(
                AgentDefinition::new(
                    "agent",
                    "1",
                    AgentModel::Scripted {
                        turns: vec![
                            ScriptedTurn::tool_call("call", "cancel_order", json!({})),
                            ScriptedTurn::text("there is no such order"),
                        ],
                    },
                )
                .with_tools(["cancel_order"]),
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
                json!("cancel order 7"),
            ))
            .await
            .unwrap();
        let expected = match known {
            Some(_) => RunStatus::Success,
            None => RunStatus::OutcomeUnknown,
        };
        assert_eq!(run.status, expected, "{run:?}");
        let events = runtime.events(&run.id, 0, 100).await.unwrap().events;
        let failure = events
            .iter()
            .find(|event| event.kind() == Some(EventKind::ToolError));
        let failure = failure.map(|event| {
            let text = |field: &str| event.payload[field].as_str().unwrap().to_owned();
            (text("code"), text("error"))
        });
        let known = known.map(|(code, message)| (code.to_owned(), message.to_owned()));
        assert_eq!(failure, known);
    }
}
