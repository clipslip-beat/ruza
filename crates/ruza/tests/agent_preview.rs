#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::{
    AgentConfig, AgentModel, DefinitionKind, DefinitionRef, Error, ModelRef, Registry, RunStatus,
    Runtime, ScriptedTurn, StartRun, Target, TargetKind, config::AgentPreviewRequest,
};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

fn registry(first: Arc<AtomicUsize>, second: Arc<AtomicUsize>) -> Registry {
    let mut registry = Registry::new();
    for (version, effects) in [("1", first), ("2", second)] {
        registry
            .register_tool::<Value, Value, _>("confirm", version, true, move |_, input| {
                effects.fetch_add(1, Ordering::SeqCst);
                Ok(input)
            })
            .unwrap();
        registry
            .register_model_source(
                ModelRef {
                    id: "preview-model".into(),
                    version: version.into(),
                },
                "preview offline scripted model",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call(
                            "confirm-call",
                            "confirm",
                            json!({"version":version}),
                        ),
                        ScriptedTurn::text(format!("done v{version}")),
                    ],
                },
            )
            .unwrap();
    }
    registry
}

fn config(version: &str) -> AgentConfig {
    AgentConfig {
        model_ref: ModelRef {
            id: "preview-model".into(),
            version: version.into(),
        },
        instructions: format!("frozen draft v{version}"),
        tool_refs: vec![DefinitionRef {
            kind: DefinitionKind::Tool,
            id: "confirm".into(),
            version: version.into(),
        }],
        delegates: Vec::new(),
        max_steps: 3,
        model_settings: Default::default(),
        structured_output: None,
        ruza_max_output_retries: 0,
        max_processor_retries: 0,
        input_processors: vec![],
        output_processors: vec![],
        tool_result_processors: vec![],
        llm_response_processors: vec![],
        context_budget: None,
        response_cache: None,
    }
}

async fn until(runtime: &Runtime, run_id: &ruza::RunId, wanted: RunStatus) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut watch = runtime.watch_run(run_id);
        loop {
            let run = runtime.get_run(run_id).await.unwrap();
            if run.status == wanted {
                return run;
            }
            assert!(
                !matches!(run.status, RunStatus::Failed | RunStatus::Canceled),
                "preview terminated abnormally: {:?}",
                run.error
            );
            assert!(
                watch.changed().await,
                "run watch channel closed unexpectedly"
            );
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn unpublished_preview_is_isolated_and_freezes_draft_through_publish_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("preview.sqlite");
    let first = Arc::new(AtomicUsize::new(0));
    let second = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(&path, registry(first.clone(), second.clone()))
        .await
        .unwrap();
    let formal = runtime.create_thread(None, None).await.unwrap();
    runtime
        .save_agent_draft("editable", 0, config("1"))
        .await
        .unwrap();
    let request = AgentPreviewRequest::new("preview-request", 1, "hello");
    let preview = runtime
        .preview_agent("editable", request.clone())
        .await
        .unwrap();
    assert_eq!(preview.source_revision, 1);
    assert_ne!(preview.thread.id, formal.id);
    assert_ne!(preview.thread.resource_id, formal.resource_id);
    assert_eq!(preview.run.thread_id, preview.thread.id);
    let reference = DefinitionRef {
        kind: DefinitionKind::Agent,
        id: "editable".into(),
        version: preview.run.target.version.clone().unwrap(),
    };
    assert!(reference.version.starts_with("preview-"));
    assert!(
        runtime
            .get_published_agent(&reference)
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        runtime
            .list_definition_versions(DefinitionKind::Agent, "editable")
            .await,
        Err(Error::NotFound(_))
    ));
    assert!(matches!(
        runtime.get_definition(&reference).await,
        Err(Error::NotFound(_))
    ));
    assert!(runtime.catalog().await.unwrap().agents.is_empty());
    assert_eq!(runtime.list_threads().await.unwrap(), vec![formal.clone()]);
    let pending = until(&runtime, &preview.run.id, RunStatus::Suspended).await;
    assert_eq!(pending.pending_approvals.len(), 1);
    assert_eq!(pending.pending_approvals[0].definition_version, "1");
    assert_eq!(first.load(Ordering::SeqCst), 0);
    runtime
        .save_agent_draft("editable", 1, config("2"))
        .await
        .unwrap();
    let published = runtime.publish_agent_config("editable", 2).await.unwrap();
    assert_eq!(published.version, "cfg-2");
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;

    let runtime = Runtime::open(&path, registry(first.clone(), second.clone()))
        .await
        .unwrap();
    let replayed = runtime.preview_agent("editable", request).await.unwrap();
    assert_eq!(replayed.run.id, preview.run.id);
    assert_eq!(replayed.thread, preview.thread);
    assert_eq!(replayed.source_revision, 1);
    runtime
        .approve_tool_call(&preview.run.id, &pending.pending_approvals[0].call_id)
        .await
        .unwrap();
    let completed = until(&runtime, &preview.run.id, RunStatus::Success).await;
    assert_eq!(completed.output, Some(json!("done v1")));
    assert_eq!(completed.target, preview.run.target);
    assert_eq!(first.load(Ordering::SeqCst), 1);
    assert_eq!(second.load(Ordering::SeqCst), 0);
    let events = runtime.events(&preview.run.id, 0, 100).await.unwrap();
    assert!(!events.events.is_empty());
    assert!(
        events
            .events
            .windows(2)
            .all(|pair| pair[0].seq < pair[1].seq)
    );
    assert_eq!(runtime.list_threads().await.unwrap(), vec![formal]);
    let versions = runtime
        .list_definition_versions(DefinitionKind::Agent, "editable")
        .await
        .unwrap();
    assert_eq!(versions.len(), 1);
    assert_eq!(versions[0].version, "cfg-2");
    assert_eq!(runtime.catalog().await.unwrap().agents[0].version, "cfg-2");
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn preview_revision_and_dependency_errors_leave_no_partial_admission() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("preview.sqlite");
    let runtime = Runtime::open(
        &path,
        registry(Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))),
    )
    .await
    .unwrap();
    runtime
        .save_agent_draft("editable", 0, config("1"))
        .await
        .unwrap();
    assert!(matches!(
        runtime
            .preview_agent("editable", AgentPreviewRequest::new("stale", 2, "hello"))
            .await,
        Err(Error::Conflict(_))
    ));
    let mut missing = config("1");
    missing.model_ref.version = "missing".into();
    runtime
        .save_agent_draft("editable", 1, missing)
        .await
        .unwrap();
    assert!(matches!(
        runtime
            .preview_agent("editable", AgentPreviewRequest::new("missing", 2, "hello"))
            .await,
        Err(Error::Conflict(_))
    ));
    let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", path.display()))
        .await
        .unwrap();
    for table in ["agent_previews", "threads", "runs", "definitions"] {
        let count: i64 =
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(count, 0, "failure must not leave behind {table} originals");
    }
    pool.close().await;
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn preview_request_is_idempotent_and_cannot_be_reused_in_a_formal_thread() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(
        dir.path().join("preview.sqlite"),
        registry(Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))),
    )
    .await
    .unwrap();
    runtime
        .save_agent_draft("editable", 0, config("1"))
        .await
        .unwrap();
    let request = AgentPreviewRequest::new("repeat", 1, "hello");
    let (first, second) = tokio::join!(
        runtime.preview_agent("editable", request.clone()),
        runtime.preview_agent("editable", request.clone())
    );
    let first = first.unwrap();
    let second = second.unwrap();
    assert_eq!(first.run.id, second.run.id);
    assert_eq!(first.thread, second.thread);
    let mut changed = request;
    changed.input = "different".into();
    assert!(matches!(
        runtime.preview_agent("editable", changed).await,
        Err(Error::Conflict(_))
    ));
    let formal = runtime.create_thread(None, None).await.unwrap();
    let request = StartRun::new(
        "formal-reuse",
        formal.id.clone(),
        Target::new(TargetKind::Agent, "editable").with_version(first.run.target.version.unwrap()),
        json!("hello"),
    );
    assert!(matches!(
        runtime.start(request).await,
        Err(Error::Invalid(message)) if message == "preview version must be run through preview entry"
    ));
    assert!(
        runtime
            .list_runs(Some(&formal.id))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        runtime.get_run(&first.run.id).await.unwrap().thread_id,
        first.thread.id
    );
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}
