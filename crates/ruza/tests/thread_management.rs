use ruza::{
    AgentDefinition, AgentModel, Error, Registry, RunStatus, Runtime, ScriptedTurn, StartRun,
    Target, TargetKind,
};
use serde_json::json;
use std::time::Duration;

async fn close(runtime: Runtime) {
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
}

#[tokio::test]
async fn thread_metadata_persists_without_losing_parallel_updates() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    let thread = runtime
        .create_thread(Some("initial title".into()), None)
        .await
        .unwrap();
    let (renamed, archived) = tokio::join!(
        runtime.update_thread(&thread.id, Some("  daily thread  ".into()), None),
        runtime.update_thread(&thread.id, None, Some(true)),
    );
    renamed.unwrap();
    archived.unwrap();
    let updated = runtime.get_thread(&thread.id).await.unwrap();
    assert_eq!(updated.title, "daily thread");
    assert!(updated.archived);
    assert_eq!(updated.created_at, thread.created_at);
    assert_eq!(updated.resource_id, thread.resource_id);
    assert!(
        runtime
            .list_threads_filtered(Some(false))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        runtime
            .list_threads_filtered(Some(true))
            .await
            .unwrap()
            .as_slice(),
        std::slice::from_ref(&updated)
    );
    assert_eq!(
        runtime.list_threads().await.unwrap().as_slice(),
        std::slice::from_ref(&updated)
    );
    close(runtime).await;
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    assert_eq!(runtime.get_thread(&thread.id).await.unwrap(), updated);
    let restored = runtime
        .update_thread(&thread.id, None, Some(false))
        .await
        .unwrap();
    assert!(!restored.archived);
    assert_eq!(restored.title, "daily thread");
    assert_eq!(
        runtime.list_threads_filtered(Some(false)).await.unwrap(),
        [restored]
    );
    close(runtime).await;
}

#[tokio::test]
async fn invalid_thread_edits_leave_metadata_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("workspace.sqlite"), Registry::new())
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    for title in [" \n\t".to_owned(), "中".repeat(201)] {
        assert!(matches!(
            runtime
                .update_thread(&thread.id, Some(title), Some(true))
                .await,
            Err(Error::Invalid(_))
        ));
    }
    assert!(matches!(
        runtime.update_thread(&thread.id, None, None).await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        runtime.get_thread(&"missing".into()).await,
        Err(Error::NotFound(_))
    ));
    assert!(matches!(
        runtime
            .update_thread(&"missing".into(), Some("标题".into()), None)
            .await,
        Err(Error::NotFound(_))
    ));
    assert_eq!(runtime.get_thread(&thread.id).await.unwrap(), thread);
    close(runtime).await;
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<serde_json::Value, serde_json::Value, _>(
            "confirm",
            "1",
            true,
            |_, input| Ok(input),
        )
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "assistant",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("call", "confirm", json!({"value": 42})),
                        ScriptedTurn::text("completed"),
                    ],
                },
            )
            .with_tools(["confirm"]),
        )
        .unwrap();
    registry
}

async fn until(runtime: &Runtime, id: &ruza::RunId, wanted: RunStatus) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == wanted {
                return run;
            }
            assert_ne!(run.status, RunStatus::Failed, "{:?}", run.error);
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn archived_thread_preserves_approval_and_idempotency_across_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    let runtime = Runtime::open(&path, registry()).await.unwrap();
    let thread = runtime
        .create_thread(Some("pending approval".into()), None)
        .await
        .unwrap();
    let request = StartRun::new(
        "original",
        &thread.id,
        Target::new(TargetKind::Agent, "assistant"),
        json!("execute"),
    );
    let run = runtime.start(request.clone()).await.unwrap();
    let waiting = until(&runtime, &run.id, RunStatus::Suspended).await;
    let call = waiting.pending_approvals[0].call_id.clone();
    let before = runtime.events(&run.id, 0, 1000).await.unwrap();
    runtime
        .update_thread(&thread.id, Some("archived".into()), Some(true))
        .await
        .unwrap();
    assert_eq!(runtime.start(request.clone()).await.unwrap().id, run.id);
    assert_eq!(
        serde_json::to_value(runtime.events(&run.id, 0, 1000).await.unwrap()).unwrap(),
        serde_json::to_value(before).unwrap()
    );
    close(runtime).await;
    let runtime = Runtime::open(&path, registry()).await.unwrap();
    assert!(runtime.get_thread(&thread.id).await.unwrap().archived);
    runtime.approve_tool_call(&run.id, &call).await.unwrap();
    let finished = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(finished.output, Some(json!("completed")));
    assert_eq!(runtime.start(request).await.unwrap().id, run.id);
    let next = StartRun::new(
        "new-request",
        &thread.id,
        Target::new(TargetKind::Agent, "assistant"),
        json!("execute again"),
    );
    assert!(matches!(
        runtime.start(next.clone()).await,
        Err(Error::Conflict(_))
    ));
    runtime
        .update_thread(&thread.id, None, Some(false))
        .await
        .unwrap();
    assert_ne!(runtime.start(next).await.unwrap().id, run.id);
    close(runtime).await;
}
