use ruza::ScriptedTurn;
use ruza::{
    AgentConfig, AgentModel, DefinitionKind, DefinitionRef, ModelRef, Registry, RunStatus, Runtime,
    StartRun, Target, TargetKind, Workflow, WorkflowNode,
};
use serde_json::json;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
struct Input {
    value: String,
}

fn turn(content: Vec<ScriptedTurn>) -> ScriptedTurn {
    content.into_iter().collect::<ScriptedTurn>()
}

fn registry(counters: &[Arc<AtomicUsize>; 2], models: bool) -> Registry {
    let mut registry = Registry::new();
    for (index, counter) in counters.iter().enumerate() {
        let version = (index + 1).to_string();
        let counter = counter.clone();
        registry
            .register_tool::<Input, Input, _>("effect", &version, true, move |_, input| {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(input)
            })
            .unwrap();
        if models {
            registry
                .register_model_source(
                    ModelRef {
                        id: "script".into(),
                        version: version.clone(),
                    },
                    "test model",
                    AgentModel::Scripted {
                        turns: vec![
                            turn(vec![ScriptedTurn::tool_call(
                                "call",
                                "effect",
                                json!({"value":format!("input-{version}")}),
                            )]),
                            turn(vec![ScriptedTurn::text(format!("done-{version}"))]),
                        ],
                    },
                )
                .unwrap();
        }
        // The host registers an exact configuration reference first; the configuration may be published after the Runtime starts.
        registry
            .register_workflow(Workflow::new(
                format!("inner-{version}"),
                "1",
                WorkflowNode::Agent {
                    id: "agent".into(),
                    agent_id: "configured".into(),
                    version: format!("cfg-{version}"),
                },
            ))
            .unwrap();
        registry
            .register_workflow(Workflow::new(
                format!("outer-{version}"),
                "1",
                WorkflowNode::sequence(
                    "root",
                    vec![WorkflowNode::Workflow {
                        id: "nested".into(),
                        workflow_id: format!("inner-{version}"),
                        version: "1".into(),
                    }],
                ),
            ))
            .unwrap();
    }
    registry
}

fn config(version: &str) -> AgentConfig {
    AgentConfig {
        model_ref: ModelRef {
            id: "script".into(),
            version: version.into(),
        },
        instructions: format!("config version {version}"),
        tool_refs: vec![DefinitionRef {
            kind: DefinitionKind::Tool,
            id: "effect".into(),
            version: version.into(),
        }],
        delegates: Vec::new(),
        max_steps: 3,
        model_settings: ruza::ModelSettings {
            max_output_tokens: 512,
            timeout: ruza::ModelTimeoutSettings { step_ms: 5_000 },
            temperature: None,
            top_p: None,
            ..Default::default()
        },
        structured_output: None,
        ruza_max_output_retries: 0,
        max_processor_retries: 0,
        input_processors: Vec::new(),
        output_processors: Vec::new(),
        tool_result_processors: vec![],
        llm_response_processors: vec![],
        context_budget: None,
        response_cache: None,
    }
}

async fn until(runtime: &Runtime, id: &ruza::RunId, status: RunStatus) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == status {
                return run;
            }
            assert_ne!(run.status, RunStatus::Failed, "{:?}", run.error);
            assert_ne!(
                run.status,
                RunStatus::Success,
                "unexpected completion: {run:?}"
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}

async fn request(runtime: &Runtime, id: &str, workflow: &str) -> StartRun {
    StartRun::new(
        id,
        runtime.create_thread(None, None).await.unwrap().id,
        Target::new(TargetKind::Workflow, workflow),
        json!("hello"),
    )
}

async fn close(runtime: Runtime) {
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
}

#[tokio::test]
async fn nested_configuration_is_resolved_at_admission_and_pinned_across_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("runtime.sqlite");
    let counters = [Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))];
    let runtime = Runtime::open(&path, registry(&counters, true))
        .await
        .unwrap();
    let before = runtime.catalog().await.unwrap();
    assert!(
        before
            .workflows
            .iter()
            .all(|entry| entry.unavailable_reason.is_some())
    );
    let missing_request = request(&runtime, "missing", "outer-1").await;
    assert!(runtime.start(missing_request.clone()).await.is_err());
    runtime
        .save_agent_draft("configured", 0, config("1"))
        .await
        .unwrap();
    runtime.publish_agent_config("configured", 1).await.unwrap();
    let reference = DefinitionRef {
        kind: DefinitionKind::Workflow,
        id: "outer-1".into(),
        version: "1".into(),
    };
    let entry = runtime.get_definition(&reference).await.unwrap();
    assert!(entry.unavailable_reason.is_none());
    assert_eq!(entry.require_approval, Some(true));
    assert!(runtime.requires_interaction(&reference).await.unwrap());
    // A failed admission neither claims the `request_id` nor creates a phantom run.
    let run = runtime.start(missing_request.clone()).await.unwrap();
    let waiting = until(&runtime, &run.id, RunStatus::Suspended).await;
    runtime
        .save_agent_draft("configured", 1, config("2"))
        .await
        .unwrap();
    runtime.publish_agent_config("configured", 2).await.unwrap();
    assert_eq!(
        runtime.start(missing_request.clone()).await.unwrap().id,
        run.id
    );
    close(runtime).await;

    let runtime = Runtime::open(&path, registry(&counters, true))
        .await
        .unwrap();
    runtime
        .approve_tool_call(&waiting.id, &waiting.pending_approvals[0].call_id)
        .await
        .unwrap();
    assert_eq!(
        until(&runtime, &run.id, RunStatus::Success).await.output,
        Some(json!("done-1"))
    );
    assert_eq!(counters[0].load(Ordering::SeqCst), 1);
    assert_eq!(counters[1].load(Ordering::SeqCst), 0);
    let next = runtime
        .start(request(&runtime, "second", "outer-2").await)
        .await
        .unwrap();
    let waiting = until(&runtime, &next.id, RunStatus::Suspended).await;
    runtime
        .approve_tool_call(&waiting.id, &waiting.pending_approvals[0].call_id)
        .await
        .unwrap();
    assert_eq!(
        until(&runtime, &next.id, RunStatus::Success).await.output,
        Some(json!("done-2"))
    );
    assert_eq!(counters[0].load(Ordering::SeqCst), 1);
    assert_eq!(counters[1].load(Ordering::SeqCst), 1);
    close(runtime).await;
}

#[tokio::test]
async fn missing_exact_publication_never_falls_back_to_current() {
    let dir = tempfile::tempdir().unwrap();
    let counters = [Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))];
    let runtime = Runtime::open(dir.path().join("runtime.sqlite"), registry(&counters, true))
        .await
        .unwrap();
    runtime
        .save_agent_draft("configured", 0, config("1"))
        .await
        .unwrap();
    runtime
        .save_agent_draft("configured", 1, config("2"))
        .await
        .unwrap();
    runtime.publish_agent_config("configured", 2).await.unwrap();
    let catalog = runtime.catalog().await.unwrap();
    assert!(
        catalog
            .workflows
            .iter()
            .find(|entry| entry.id == "outer-1")
            .unwrap()
            .unavailable_reason
            .is_some()
    );
    assert!(
        catalog
            .workflows
            .iter()
            .find(|entry| entry.id == "outer-2")
            .unwrap()
            .unavailable_reason
            .is_none()
    );
    let missing = request(&runtime, "missing-version", "outer-1").await;
    assert!(runtime.start(missing).await.is_err());
    assert_eq!(counters[0].load(Ordering::SeqCst), 0);
    assert_eq!(counters[1].load(Ordering::SeqCst), 0);
    close(runtime).await;
}

#[tokio::test]
async fn missing_model_source_keeps_runtime_open_but_blocks_old_approval_and_new_run() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("runtime.sqlite");
    let counters = [Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))];
    let runtime = Runtime::open(&path, registry(&counters, true))
        .await
        .unwrap();
    runtime
        .save_agent_draft("configured", 0, config("1"))
        .await
        .unwrap();
    runtime.publish_agent_config("configured", 1).await.unwrap();
    let run = runtime
        .start(request(&runtime, "old", "outer-1").await)
        .await
        .unwrap();
    let waiting = until(&runtime, &run.id, RunStatus::Suspended).await;
    close(runtime).await;

    let runtime = Runtime::open(&path, registry(&counters, false))
        .await
        .unwrap();
    let entry = runtime
        .list_definition_versions(DefinitionKind::Workflow, "outer-1")
        .await
        .unwrap()
        .remove(0);
    assert!(entry.unavailable_reason.is_some());
    assert_eq!(entry.require_approval, None);
    assert!(
        runtime
            .approve_tool_call(&waiting.id, &waiting.pending_approvals[0].call_id)
            .await
            .is_err()
    );
    let fresh = request(&runtime, "new", "outer-1").await;
    assert!(runtime.start(fresh).await.is_err());
    assert_eq!(counters[0].load(Ordering::SeqCst), 0);
    assert_eq!(counters[1].load(Ordering::SeqCst), 0);
    close(runtime).await;
}

#[tokio::test]
async fn parallel_nodes_keep_distinct_versions_of_the_same_configured_agent() {
    let dir = tempfile::tempdir().unwrap();
    let counters = [Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))];
    let mut registry = registry(&counters, true);
    registry
        .register_workflow(Workflow::new(
            "mixed",
            "1",
            WorkflowNode::Parallel {
                id: "root".into(),
                branches: (1..=2)
                    .map(|version| WorkflowNode::Agent {
                        id: format!("agent-{version}"),
                        agent_id: "configured".into(),
                        version: format!("cfg-{version}"),
                    })
                    .collect(),
                max_concurrency: 2,
            },
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("runtime.sqlite"), registry)
        .await
        .unwrap();
    for revision in 1..=2 {
        runtime
            .save_agent_draft("configured", revision - 1, config(&revision.to_string()))
            .await
            .unwrap();
        runtime
            .publish_agent_config("configured", revision)
            .await
            .unwrap();
    }
    let run = runtime
        .start(request(&runtime, "mixed-request", "mixed").await)
        .await
        .unwrap();
    let waiting = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let run = runtime.get_run(&run.id).await.unwrap();
            if run.pending_approvals.len() == 2 {
                return run;
            }
            assert_ne!(run.status, RunStatus::Failed, "{:?}", run.error);
            assert_ne!(
                run.status,
                RunStatus::Success,
                "unexpected completion: {run:?}"
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    for approval in waiting.pending_approvals {
        runtime
            .approve_tool_call(&approval.run_id, &approval.call_id)
            .await
            .unwrap();
    }
    assert_eq!(
        until(&runtime, &run.id, RunStatus::Success).await.output,
        Some(json!({"agent-1":"done-1","agent-2":"done-2"}))
    );
    assert_eq!(counters[0].load(Ordering::SeqCst), 1);
    assert_eq!(counters[1].load(Ordering::SeqCst), 1);
    close(runtime).await;
}
