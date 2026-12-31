//! Hidden preview rules only affect presentation; the execution identity cannot be reused through the regular entry point.
#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::{
    AgentConfig, AgentDefinition, AgentModel, AgentPreviewRequest, DefinitionKind, DefinitionRef,
    Error, ModelRef, Registry, RunStatus, Runtime, ScriptedTurn, StartRun, Target, TargetKind,
    Workflow, WorkflowNode,
    eval::{DatasetItem, ExperimentSpec, Scorer, ScorerKind},
    harness::TaskSpec,
    memory::{ContextWindow, MemoryScope},
};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

fn registry(effects: Arc<AtomicUsize>, preview_version: Option<&str>) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("confirm", "1", true, move |_, value| {
            effects.fetch_add(1, Ordering::SeqCst);
            Ok(value)
        })
        .unwrap();
    for (id, turns) in [
        (
            "approval",
            vec![
                ScriptedTurn::tool_call("call", "confirm", json!({"value":1})),
                ScriptedTurn::text("approved"),
            ],
        ),
        ("plain", vec![ScriptedTurn::text("完成")]),
    ] {
        registry
            .register_model_source(
                ModelRef {
                    id: id.into(),
                    version: "1".into(),
                },
                "offline regression model",
                AgentModel::Scripted { turns },
            )
            .unwrap();
    }
    registry
        .register_agent(AgentDefinition::new(
            "formal",
            "1",
            AgentModel::Scripted {
                turns: vec![ScriptedTurn::text("production result")],
            },
        ))
        .unwrap();
    if let Some(version) = preview_version {
        registry
            .register_workflow(Workflow::new(
                "wrapper",
                "1",
                WorkflowNode::Agent {
                    id: "preview-agent".into(),
                    agent_id: "draft".into(),
                    version: version.into(),
                },
            ))
            .unwrap();
        registry
            .register_workflow(Workflow::new(
                "outer",
                "1",
                WorkflowNode::Workflow {
                    id: "inner".into(),
                    workflow_id: "wrapper".into(),
                    version: "1".into(),
                },
            ))
            .unwrap();
    }
    registry
}

fn config(approval: bool) -> AgentConfig {
    serde_json::from_value(json!({
        "model_ref":{"id":if approval {"approval"} else {"plain"},"version":"1"},
        "instructions":"preview boundary regression",
        "tool_refs":if approval {
            vec![json!({"kind":"tool","id":"confirm","version":"1"})]
        } else { vec![] },
        "max_steps":3
    }))
    .unwrap()
}

async fn until(runtime: &Runtime, id: &ruza::RunId, wanted: RunStatus) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut watch = runtime.watch_run(id);
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == wanted {
                return run;
            }
            assert!(
                !matches!(
                    run.status,
                    RunStatus::Failed | RunStatus::Canceled | RunStatus::OutcomeUnknown
                ),
                "run terminated abnormally: {run:?}"
            );
            assert!(
                watch.changed().await,
                "run watch channel closed prematurely"
            );
        }
    })
    .await
    .expect("timed out waiting for run status")
}

fn assert_preview_rejected<T: std::fmt::Debug>(result: ruza::Result<T>) {
    assert!(
        matches!(result, Err(Error::Invalid(ref message)) if message == "preview version must be run through preview entry"),
        "production entry point should reject preview version: {result:?}"
    );
}

#[tokio::test]
async fn workflow_cannot_reuse_preview_but_original_approval_recovers() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("preview.sqlite");
    let effects = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(&path, registry(effects.clone(), None))
        .await
        .unwrap();
    let formal = runtime.create_thread(None, None).await.unwrap();
    runtime
        .save_agent_draft("draft", 0, config(true))
        .await
        .unwrap();
    let request = AgentPreviewRequest::new("preview", 1, "please approve");
    let preview = runtime
        .preview_agent("draft", request.clone())
        .await
        .unwrap();
    let pending = until(&runtime, &preview.run.id, RunStatus::Suspended).await;
    let version = preview.run.target.version.as_deref().unwrap();
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;

    let runtime = Runtime::open(&path, registry(effects.clone(), Some(version)))
        .await
        .unwrap();
    for (kind, id, version) in [
        (TargetKind::Agent, "draft", version),
        (TargetKind::Workflow, "wrapper", "1"),
        (TargetKind::Workflow, "outer", "1"),
    ] {
        assert_preview_rejected(
            runtime
                .start(StartRun::new(
                    format!("reject-{id}"),
                    &formal.id,
                    Target::new(kind, id).with_version(version),
                    json!("production execution forbidden"),
                ))
                .await,
        );
    }
    assert!(
        runtime
            .list_runs(Some(&formal.id))
            .await
            .unwrap()
            .is_empty()
    );
    assert!(runtime.list_runs(None).await.unwrap().is_empty());
    assert_eq!(runtime.list_threads().await.unwrap(), vec![formal]);
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    let replay = runtime.preview_agent("draft", request).await.unwrap();
    assert_eq!(replay.run.id, preview.run.id);
    let call_id = &pending.pending_approvals[0].call_id;
    runtime
        .approve_tool_call(&preview.run.id, call_id)
        .await
        .unwrap();
    let completed = until(&runtime, &preview.run.id, RunStatus::Success).await;
    assert_eq!(completed.output, Some(json!("approved")));
    runtime
        .approve_tool_call(&preview.run.id, call_id)
        .await
        .unwrap();
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn preview_thread_memory_and_context_remain_addressable() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(
        dir.path().join("preview.sqlite"),
        registry(Arc::new(AtomicUsize::new(0)), None),
    )
    .await
    .unwrap();
    let formal = runtime.create_thread(None, None).await.unwrap();
    runtime
        .save_agent_draft("draft", 0, config(false))
        .await
        .unwrap();
    let preview = runtime
        .preview_agent(
            "draft",
            AgentPreviewRequest::new("preview", 1, "test message"),
        )
        .await
        .unwrap();
    until(&runtime, &preview.run.id, RunStatus::Success).await;
    let scope = MemoryScope {
        resource_id: preview.thread.resource_id.clone(),
        thread_id: Some(preview.thread.id.clone()),
    };
    assert!(runtime.get_working_memory(&scope).await.unwrap().is_none());
    let saved = runtime
        .update_working_memory(&scope, 0, "preview memory")
        .await
        .unwrap();
    assert_eq!(
        runtime.get_working_memory(&scope).await.unwrap(),
        Some(saved)
    );
    let messages = runtime
        .context_messages(&scope, ContextWindow::default())
        .await
        .unwrap();
    assert!(!messages.is_empty());
    assert_eq!(
        messages,
        runtime.messages(&preview.thread.id).await.unwrap()
    );
    let wrong_scope = MemoryScope {
        resource_id: formal.resource_id.clone(),
        thread_id: scope.thread_id,
    };
    assert!(matches!(
        runtime.get_working_memory(&wrong_scope).await,
        Err(Error::NotFound(_))
    ));
    assert!(matches!(
        runtime
            .context_messages(&wrong_scope, ContextWindow::default())
            .await,
        Err(Error::NotFound(_))
    ));
    assert_eq!(runtime.list_threads().await.unwrap(), vec![formal]);
    assert!(runtime.list_runs(None).await.unwrap().is_empty());
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn experiment_judge_and_task_reject_preview_before_persisting() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(
        dir.path().join("preview.sqlite"),
        registry(Arc::new(AtomicUsize::new(0)), None),
    )
    .await
    .unwrap();
    runtime
        .save_agent_draft("draft", 0, config(false))
        .await
        .unwrap();
    let preview = runtime
        .preview_agent("draft", AgentPreviewRequest::new("preview", 1, "input"))
        .await
        .unwrap();
    until(&runtime, &preview.run.id, RunStatus::Success).await;
    let reference = DefinitionRef {
        kind: DefinitionKind::Agent,
        id: "draft".into(),
        version: preview.run.target.version.unwrap(),
    };
    let dataset = runtime
        .save_dataset_version(
            "dataset",
            vec![DatasetItem {
                id: "case".into(),
                input: json!("input"),
                expected: json!("result"),
            }],
        )
        .await
        .unwrap();
    for judge in [false, true] {
        assert_preview_rejected(
            runtime
                .start_experiment(ExperimentSpec {
                    request_id: format!("experiment-{judge}"),
                    dataset: dataset.reference.clone(),
                    target: if judge {
                        DefinitionRef {
                            kind: DefinitionKind::Agent,
                            id: "formal".into(),
                            version: "1".into(),
                        }
                    } else {
                        reference.clone()
                    },
                    scorers: vec![Scorer {
                        id: "score".into(),
                        version: "1".into(),
                        kind: if judge {
                            ScorerKind::Judge {
                                agent: reference.clone(),
                                rubric: "evaluate result".into(),
                            }
                        } else {
                            ScorerKind::Exact
                        },
                    }],
                })
                .await,
        );
    }
    assert_preview_rejected(
        runtime
            .enqueue_task(TaskSpec {
                request_id: "preview-task".into(),
                target: reference,
                input: json!("input"),
                due_at: chrono::Utc::now() + chrono::Duration::hours(1),
            })
            .await,
    );
    assert!(runtime.list_experiments().await.unwrap().is_empty());
    assert!(runtime.list_tasks().await.unwrap().is_empty());
    assert!(runtime.list_threads().await.unwrap().is_empty());
    assert!(runtime.list_runs(None).await.unwrap().is_empty());
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}
