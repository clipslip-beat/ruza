#[path = "support/workspace.rs"]
mod workspace_support;
use std::time::Duration;

use chrono::{Duration as ChronoDuration, Utc};
use ruza::{
    DefinitionKind, DefinitionRef, Error, Registry, RunStatus, Runtime, StartRun, Target,
    TargetKind, Workflow, WorkflowNode,
    harness::{EnqueueState, TaskSpec},
};
use serde_json::json;

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry
        .register_workflow(Workflow::new(
            "wait",
            "1",
            WorkflowNode::wait_input::<String>("input", "input"),
        ))
        .unwrap();
    registry
}

fn spec(request: &str, due_at: chrono::DateTime<Utc>) -> TaskSpec {
    TaskSpec {
        request_id: request.into(),
        target: DefinitionRef {
            kind: DefinitionKind::Workflow,
            id: "wait".into(),
            version: "1".into(),
        },
        input: json!(null),
        due_at,
    }
}

async fn wait_bound(runtime: &Runtime, id: &str) -> ruza::RunId {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(run) = runtime.get_task(id).await.unwrap().run_id {
                break run;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn cold_reopen_dispatches_once_and_preserves_cancelled_queue() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tasks.sqlite");
    let runtime = Runtime::open(&path, registry()).await.unwrap();
    let future = Utc::now() + ChronoDuration::milliseconds(600);
    let task = runtime.enqueue_task(spec("task", future)).await.unwrap();
    assert_eq!(
        runtime.enqueue_task(spec("task", future)).await.unwrap(),
        task
    );
    assert!(matches!(
        runtime
            .enqueue_task(spec("task", future + ChronoDuration::seconds(1)))
            .await,
        Err(Error::Conflict(_))
    ));
    let cancelled = runtime.enqueue_task(spec("cancel", future)).await.unwrap();
    assert_eq!(
        runtime
            .cancel_task(&cancelled.id)
            .await
            .unwrap()
            .enqueue_state,
        Some(EnqueueState::Cancelled)
    );
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;
    tokio::time::sleep(Duration::from_millis(700)).await;
    let runtime = Runtime::open(&path, registry()).await.unwrap();
    let run_id = wait_bound(&runtime, &task.id).await;
    assert_eq!(runtime.get_task(&cancelled.id).await.unwrap().run_id, None);
    assert_eq!(runtime.list_tasks().await.unwrap().len(), 2);
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;
    let runtime = Runtime::open(&path, registry()).await.unwrap();
    assert_eq!(wait_bound(&runtime, &task.id).await, run_id);
    assert_eq!(runtime.list_runs(None).await.unwrap().len(), 1);
    runtime.cancel_task(&task.id).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let run = runtime.get_run(&run_id).await.unwrap();
            if run.status == RunStatus::Canceled {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn task_and_regular_run_cannot_share_request_identity() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("identity.sqlite"), registry())
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let task = runtime
        .enqueue_task(spec("reserved", Utc::now() + ChronoDuration::hours(1)))
        .await
        .unwrap();
    let target = Target::new(TargetKind::Workflow, "wait").with_version("1");
    assert!(matches!(
        runtime
            .start(StartRun::new(
                "reserved",
                &thread.id,
                target.clone(),
                json!(null)
            ))
            .await,
        Err(Error::Conflict(_))
    ));
    runtime
        .start(StartRun::new("existing", &thread.id, target, json!(null)))
        .await
        .unwrap();
    assert!(matches!(
        runtime.enqueue_task(spec("existing", Utc::now())).await,
        Err(Error::Conflict(_))
    ));
    runtime.cancel_task(&task.id).await.unwrap();
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn drop_releases_workspace_without_shutdown() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("drop.sqlite");
    let runtime = Runtime::open(&path, registry()).await.unwrap();
    let task = runtime
        .enqueue_task(spec("drop", Utc::now() + ChronoDuration::hours(1)))
        .await
        .unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;
    let reopened = Runtime::open(&path, registry()).await.unwrap();
    assert_eq!(
        reopened.get_task(&task.id).await.unwrap().enqueue_state,
        Some(EnqueueState::Queued)
    );
    reopened.shutdown(Duration::from_secs(3)).await.unwrap();
}
