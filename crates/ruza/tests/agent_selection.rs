use ruza::{
    AgentDefinition, AgentModel, AgentSelection, DefinitionKind, DefinitionRef, Error, ModelRef,
    Registry, RunStatus, Runtime, ScriptedTurn, StartRun, Target, TargetKind,
};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

fn model_ref(id: &str) -> ModelRef {
    ModelRef {
        id: id.into(),
        version: "1".into(),
    }
}

fn registry(
    selector_calls: Arc<AtomicUsize>,
    selected_effects: Arc<AtomicUsize>,
    switch: bool,
) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("allowed", "1", true, move |_, value| {
            selected_effects.fetch_add(1, Ordering::SeqCst);
            Ok(value)
        })
        .unwrap();
    registry
        .register_tool::<Value, Value, _>("other", "1", false, |_, value| Ok(value))
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "agent",
                "1",
                AgentModel::Scripted {
                    turns: vec![ScriptedTurn::text("default model")],
                },
            )
            .with_tools(["allowed", "other"]),
        )
        .unwrap();
    registry
        .register_model_source(
            model_ref("alternate"),
            "alternate",
            AgentModel::Scripted {
                turns: vec![
                    ScriptedTurn::tool_call("selected", "allowed", json!({})),
                    ScriptedTurn::text("selected model"),
                ],
            },
        )
        .unwrap();
    registry
        .register_agent_selector(
            DefinitionRef {
                kind: DefinitionKind::Agent,
                id: "agent".into(),
                version: "1".into(),
            },
            [model_ref("alternate")],
            move |context| {
                selector_calls.fetch_add(1, Ordering::SeqCst);
                if context["profile"] == "unknown" {
                    return Ok(AgentSelection {
                        model: None,
                        tools: Some(vec!["unbound".into()]),
                    });
                }
                if context["profile"] == "alternate" && switch {
                    Ok(AgentSelection {
                        model: Some(model_ref("alternate")),
                        tools: Some(vec!["allowed".into()]),
                    })
                } else {
                    Ok(AgentSelection::default())
                }
            },
        )
        .unwrap();
    registry
}

async fn wait_for(runtime: &Runtime, id: &ruza::RunId, status: RunStatus) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == status {
                return run;
            }
            assert_ne!(run.status, RunStatus::Failed, "{run:?}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn freezes_authorized_selection_before_run_and_reuses_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("selection.sqlite");
    let selectors = Arc::new(AtomicUsize::new(0));
    let effects = Arc::new(AtomicUsize::new(0));
    let open = |enabled| registry(selectors.clone(), effects.clone(), enabled);
    let runtime = Runtime::open(&db, open(true)).await.unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let request = StartRun::new(
        "selected",
        &thread.id,
        Target::new(TargetKind::Agent, "agent"),
        json!("task"),
    )
    .with_request_context(json!({"profile":"alternate"}));
    let run = runtime.start(request.clone()).await.unwrap();
    let before = wait_for(&runtime, &run.id, RunStatus::Suspended).await;
    let call = before.pending_approvals[0].call_id.clone();
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);

    let runtime = Runtime::open(&db, open(false)).await.unwrap();
    assert_eq!(runtime.start(request.clone()).await.unwrap().id, run.id);
    runtime.approve_tool_call(&run.id, &call).await.unwrap();
    let finished = wait_for(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(finished.output, Some(json!("selected model")));
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert_eq!(selectors.load(Ordering::SeqCst), 1);

    let invalid = StartRun {
        request_id: "invalid".into(),
        request_context: json!({"profile":"unknown"}),
        ..request
    };
    assert!(matches!(
        runtime.start(invalid).await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(runtime.list_runs(Some(&thread.id)).await.unwrap().len(), 1);
}
