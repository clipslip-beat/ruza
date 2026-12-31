//! Draft previews use real admission, approval and durable recovery while staying isolated from the published catalog and release pointers.
#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::{
    AgentConfig, AgentModel, AgentPreviewRequest, Error, ModelRef, Registry, RunStatus, Runtime,
    ScriptedTurn, StartRun, Target, TargetKind,
};
use serde_json::{Value, json};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

fn registry(first: Arc<AtomicUsize>, second: Arc<AtomicUsize>) -> Registry {
    let mut registry = Registry::new();
    for (version, calls) in [("1", first), ("2", second)] {
        registry
            .register_tool::<Value, Value, _>("effect", version, true, move |_, input| {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(input)
            })
            .unwrap();
        registry
            .register_model_source(
                ModelRef {
                    id: "offline".into(),
                    version: version.into(),
                },
                "offline test",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("call", "effect", json!({"value":"once"})),
                        ScriptedTurn::text(format!("done-v{version}")),
                    ],
                },
            )
            .unwrap();
    }
    registry
        .register_processor("reject", "1", json!({"type":"object"}), |_, _, _| {
            Err(Error::Invalid("test admission failure".into()))
        })
        .unwrap();
    registry
}

fn config(version: &str) -> AgentConfig {
    serde_json::from_value(json!({
        "model_ref":{"id":"offline","version":version},
        "instructions":format!("instructions-v{version}"),
        "tool_refs":[{"kind":"tool","id":"effect","version":version}],
        "max_steps":3,
        "model_settings":{"max_output_tokens":1024,"timeout":{"step_ms":10000}}
    }))
    .unwrap()
}

async fn until(runtime: &Runtime, id: &ruza::RunId, wanted: RunStatus) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == wanted {
                return run;
            }
            assert_ne!(run.status, RunStatus::Failed, "run failed: {:?}", run.error);
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("timed out waiting for preview status")
}

async fn counts(path: &Path) -> (i64, i64, i64, i64) {
    let options = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(path)
        .read_only(true);
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .unwrap();
    let result = sqlx::query_as("SELECT (SELECT count(*) FROM threads),(SELECT count(*) FROM runs),(SELECT count(*) FROM agent_previews),(SELECT count(*) FROM agent_snapshots)")
        .fetch_one(&pool).await.unwrap();
    pool.close().await;
    result
}

#[tokio::test]
async fn unpublished_preview_is_isolated_and_recovers_frozen_config_after_draft_and_publish_change()
{
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("preview.sqlite");
    let first = Arc::new(AtomicUsize::new(0));
    let second = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(&path, registry(first.clone(), second.clone()))
        .await
        .unwrap();
    let normal = runtime
        .create_thread(Some("production thread".into()), None)
        .await
        .unwrap();
    runtime
        .save_agent_draft("draft", 0, config("1"))
        .await
        .unwrap();
    let request = AgentPreviewRequest::new("preview-once", 1, "preview");
    let preview = runtime
        .preview_agent("draft", request.clone())
        .await
        .unwrap();
    assert_eq!(preview.source_revision, 1);
    assert_ne!(preview.thread.id, normal.id);
    assert_eq!(
        preview.thread.resource_id,
        format!("preview:{}", preview.thread.id)
    );
    assert_eq!(preview.run.thread_id, preview.thread.id);
    assert!(
        preview
            .run
            .target
            .version
            .as_deref()
            .unwrap()
            .starts_with("preview-")
    );
    let pending = until(&runtime, &preview.run.id, RunStatus::Suspended).await;
    assert_eq!(runtime.list_threads().await.unwrap(), vec![normal.clone()]);
    assert!(runtime.list_runs(None).await.unwrap().is_empty());
    assert_eq!(
        runtime.list_runs(Some(&preview.thread.id)).await.unwrap(),
        vec![pending.clone()]
    );
    assert_eq!(runtime.get_run(&preview.run.id).await.unwrap(), pending);
    assert!(runtime.catalog().await.unwrap().agents.is_empty());
    assert!(matches!(
        runtime
            .start(StartRun::new(
                "invalid-preview-escape",
                normal.id.clone(),
                preview.run.target.clone(),
                json!("production thread does not admit preview definitions"),
            ))
            .await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        runtime
            .start(StartRun::new(
                "unpublished",
                normal.id.clone(),
                Target::new(TargetKind::Agent, "draft"),
                json!("unpublished"),
            ))
            .await,
        Err(Error::NotFound(_))
    ));
    runtime
        .save_agent_draft("draft", 1, config("2"))
        .await
        .unwrap();
    let published = runtime.publish_agent_config("draft", 2).await.unwrap();
    assert_eq!(published.version, "cfg-2");
    let again = runtime
        .preview_agent("draft", request.clone())
        .await
        .unwrap();
    assert_eq!(again.thread, preview.thread);
    assert_eq!(again.run.id, preview.run.id);
    assert_eq!(again.source_revision, 1);
    assert!(matches!(
        runtime
            .preview_agent(
                "draft",
                AgentPreviewRequest::new("preview-once", 1, "tampered input")
            )
            .await,
        Err(Error::Conflict(_))
    ));
    runtime
        .save_agent_draft("other", 0, config("1"))
        .await
        .unwrap();
    assert!(matches!(
        runtime.preview_agent("other", request.clone()).await,
        Err(Error::Conflict(_))
    ));
    assert!(matches!(
        runtime
            .preview_agent(
                "draft",
                AgentPreviewRequest::new("stale-revision", 1, "stale revision")
            )
            .await,
        Err(Error::Conflict(_))
    ));
    assert_eq!(counts(&path).await, (2, 1, 1, 1));
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;

    let recovered = Runtime::open(&path, registry(first.clone(), second.clone()))
        .await
        .unwrap();
    assert_eq!(recovered.list_threads().await.unwrap(), vec![normal]);
    assert!(recovered.list_runs(None).await.unwrap().is_empty());
    assert_eq!(
        recovered.list_runs(Some(&preview.thread.id)).await.unwrap(),
        vec![recovered.get_run(&preview.run.id).await.unwrap()]
    );
    assert_eq!(
        recovered
            .get_agent_draft("draft")
            .await
            .unwrap()
            .unwrap()
            .revision,
        2
    );
    assert_eq!(
        recovered.catalog().await.unwrap().agents[0].version,
        "cfg-2"
    );
    let replay = recovered
        .preview_agent("draft", request.clone())
        .await
        .unwrap();
    assert_eq!(replay.thread, preview.thread);
    assert_eq!(replay.run.id, preview.run.id);
    let call_id = &pending.pending_approvals[0].call_id;
    recovered
        .approve_tool_call(&preview.run.id, call_id)
        .await
        .unwrap();
    let completed = until(&recovered, &preview.run.id, RunStatus::Success).await;
    assert_eq!(completed.output, Some(json!("done-v1")));
    assert_eq!(first.load(Ordering::SeqCst), 1);
    assert_eq!(second.load(Ordering::SeqCst), 0);
    recovered
        .approve_tool_call(&preview.run.id, call_id)
        .await
        .unwrap();
    assert_eq!(
        recovered.preview_agent("draft", request).await.unwrap().run,
        completed
    );
    assert_eq!(counts(&path).await, (2, 1, 1, 1));
    recovered.shutdown(Duration::from_secs(2)).await.unwrap();
    assert_eq!(first.load(Ordering::SeqCst), 1);
    assert_eq!(second.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn failed_preview_input_processor_rolls_back_thread_config_run_and_snapshot_together() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("preview.sqlite");
    let runtime = Runtime::open(
        &path,
        registry(Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))),
    )
    .await
    .unwrap();
    let mut failing = config("1");
    failing.input_processors = vec![ruza::processors::ProcessorRef::new(
        "reject",
        "1",
        json!({}),
    )];
    runtime.save_agent_draft("draft", 0, failing).await.unwrap();
    assert!(
        runtime
            .preview_agent("draft", AgentPreviewRequest::new("retryable", 1, "fail"))
            .await
            .is_err()
    );
    assert_eq!(counts(&path).await, (0, 0, 0, 0));
    assert!(runtime.list_threads().await.unwrap().is_empty());
    assert!(runtime.catalog().await.unwrap().agents.is_empty());
    assert_eq!(
        runtime
            .get_agent_draft("draft")
            .await
            .unwrap()
            .unwrap()
            .revision,
        1
    );
    // The failure did not claim the `request_id`; after fixing the draft the same request identity can be admitted again.
    runtime
        .save_agent_draft("draft", 1, config("1"))
        .await
        .unwrap();
    let preview = runtime
        .preview_agent(
            "draft",
            AgentPreviewRequest::new("retryable", 2, "admitted successfully"),
        )
        .await
        .unwrap();
    until(&runtime, &preview.run.id, RunStatus::Suspended).await;
    assert_eq!(counts(&path).await, (1, 1, 1, 1));
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}
