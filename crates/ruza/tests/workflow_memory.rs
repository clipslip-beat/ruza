#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::memory::{MemoryScope, MemoryUpdateInput, WorkingMemoryTarget};
use ruza::{Registry, RunStatus, Runtime, StartRun, Target, TargetKind, Workflow, WorkflowNode};
use serde_json::json;
use std::time::Duration;

fn registry(require_approval: bool) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_working_memory_tool(WorkingMemoryTarget::Thread, require_approval)
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "memory",
            "1",
            WorkflowNode::tool("update", "ruza_memory_update"),
        ))
        .unwrap();
    registry
}

async fn until(runtime: &Runtime, id: &ruza::RunId, status: RunStatus) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == status {
                break run;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn approved_memory_update_is_atomic_and_idempotent_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("memory.sqlite");
    let runtime = Runtime::open(&db, registry(true)).await.unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let scope = MemoryScope {
        resource_id: thread.resource_id.clone(),
        thread_id: Some(thread.id.clone()),
    };
    let input = MemoryUpdateInput {
        expected_revision: 0,
        content: "save".into(),
    };
    let run = runtime
        .start(StartRun::new(
            "memory-request",
            &thread.id,
            Target::new(TargetKind::Workflow, "memory"),
            serde_json::to_value(input).unwrap(),
        ))
        .await
        .unwrap();
    let waiting = until(&runtime, &run.id, RunStatus::Suspended).await;
    assert!(runtime.get_working_memory(&scope).await.unwrap().is_none());
    let approval_id = waiting.pending_approvals[0].call_id.clone();
    runtime
        .approve_tool_call(&run.id, &approval_id)
        .await
        .unwrap();
    let completed = until(&runtime, &run.id, RunStatus::Success).await;
    let memory = runtime.get_working_memory(&scope).await.unwrap().unwrap();
    assert_eq!(memory.revision, 1);
    assert_eq!(memory.content, "save");
    let resource_scope = MemoryScope {
        resource_id: thread.resource_id.clone(),
        thread_id: None,
    };
    assert!(
        runtime
            .get_working_memory(&resource_scope)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(completed.completed_output().unwrap()["revision"], json!(1));
    let events = runtime.events(&run.id, 0, 100).await.unwrap();
    assert_eq!(
        events
            .events
            .iter()
            .filter(|event| event.event_type == "tool-result")
            .count(),
        1
    );
    assert!(
        !events
            .events
            .iter()
            .any(|event| event.event_type == "ruza-tool-outcome-unknown")
    );
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&db).await;
    let runtime = Runtime::open(&db, registry(true)).await.unwrap();
    runtime
        .approve_tool_call(&run.id, &approval_id)
        .await
        .unwrap();
    assert_eq!(
        runtime
            .get_working_memory(&scope)
            .await
            .unwrap()
            .unwrap()
            .revision,
        1
    );
}

#[tokio::test]
async fn stale_memory_revision_is_known_failure_without_mutation() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("stale.sqlite"), registry(false))
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let scope = MemoryScope {
        resource_id: thread.resource_id.clone(),
        thread_id: Some(thread.id.clone()),
    };
    let input = MemoryUpdateInput {
        expected_revision: 1,
        content: "should not save".into(),
    };
    let run = runtime
        .start(StartRun::new(
            "stale",
            &thread.id,
            Target::new(TargetKind::Workflow, "memory"),
            serde_json::to_value(input).unwrap(),
        ))
        .await
        .unwrap();
    let failed = until(&runtime, &run.id, RunStatus::Failed).await;
    assert_eq!(
        failed.error.unwrap().code,
        ruza::ErrorCode::MemoryUpdateFailed
    );
    assert!(runtime.get_working_memory(&scope).await.unwrap().is_none());
    let events = runtime.events(&run.id, 0, 100).await.unwrap();
    assert!(
        !events
            .events
            .iter()
            .any(|event| event.event_type == "ruza-tool-outcome-unknown")
    );
}

#[tokio::test]
async fn failed_event_commit_rolls_back_memory_and_call() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("rollback.sqlite");
    let runtime = Runtime::open(&db, registry(true)).await.unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let scope = MemoryScope {
        resource_id: thread.resource_id.clone(),
        thread_id: Some(thread.id.clone()),
    };
    let input = MemoryUpdateInput {
        expected_revision: 0,
        content: "rollback".into(),
    };
    let run = runtime
        .start(StartRun::new(
            "rollback",
            &thread.id,
            Target::new(TargetKind::Workflow, "memory"),
            serde_json::to_value(input).unwrap(),
        ))
        .await
        .unwrap();
    let waiting = until(&runtime, &run.id, RunStatus::Suspended).await;
    let options = sqlx::sqlite::SqliteConnectOptions::new().filename(&db);
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .unwrap();
    sqlx::query("CREATE TRIGGER test_reject_result BEFORE INSERT ON events WHEN json_extract(NEW.data,'$.type')='tool-result' BEGIN SELECT RAISE(ABORT,'test failure'); END")
        .execute(&pool).await.unwrap();
    runtime
        .approve_tool_call(&waiting.id, &waiting.pending_approvals[0].call_id)
        .await
        .unwrap();
    until(&runtime, &run.id, RunStatus::Failed).await;
    assert!(runtime.get_working_memory(&scope).await.unwrap().is_none());
    let row: (String, i64) = sqlx::query_as("SELECT status,attempt_no FROM calls WHERE run_id=?")
        .bind(&run.id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(row, ("approved".into(), 0));
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM tool_attempts WHERE call_id IN (SELECT id FROM calls WHERE run_id=?)",
    )
    .bind(&run.id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(count, 0);
}

#[tokio::test]
async fn model_supplied_scope_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("scope.sqlite"), registry(false))
        .await
        .unwrap();
    let owner = runtime.create_thread(None, None).await.unwrap();
    let other = runtime.create_thread(None, None).await.unwrap();
    let forged = json!({"scope":{"resource_id":other.resource_id,"thread_id":other.id},"expected_revision":0,"content":"unauthorized"});
    let result = runtime
        .start(StartRun::new(
            "scope",
            &owner.id,
            Target::new(TargetKind::Workflow, "memory"),
            forged,
        ))
        .await;
    match result {
        Err(ruza::Error::Invalid(_)) => {}
        Ok(run) => {
            let failed = until(&runtime, &run.id, RunStatus::Failed).await;
            assert_eq!(
                failed.error.unwrap().code,
                ruza::ErrorCode::InvalidToolInput
            );
            assert!(failed.pending_approvals.is_empty());
        }
        Err(error) => panic!("unexpected error: {error}"),
    }
    let scope = MemoryScope {
        resource_id: owner.resource_id.clone(),
        thread_id: Some(owner.id.clone()),
    };
    assert!(runtime.get_working_memory(&scope).await.unwrap().is_none());
    let other_scope = MemoryScope {
        resource_id: other.resource_id.clone(),
        thread_id: Some(other.id.clone()),
    };
    assert!(
        runtime
            .get_working_memory(&other_scope)
            .await
            .unwrap()
            .is_none()
    );
    let resource_scope = MemoryScope {
        resource_id: owner.resource_id.clone(),
        thread_id: None,
    };
    assert!(
        runtime
            .get_working_memory(&resource_scope)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn resource_memory_requires_explicit_host_target() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_working_memory_tool(WorkingMemoryTarget::Resource, false)
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "memory",
            "1",
            WorkflowNode::tool("update", "ruza_memory_update"),
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("resource.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "resource",
            &thread.id,
            Target::new(TargetKind::Workflow, "memory"),
            json!({"expected_revision":0,"content":"shared"}),
        ))
        .await
        .unwrap();
    let completed = until(&runtime, &run.id, RunStatus::Success).await;
    let resource = MemoryScope {
        resource_id: thread.resource_id.clone(),
        thread_id: None,
    };
    let thread_scope = MemoryScope {
        resource_id: thread.resource_id.clone(),
        thread_id: Some(thread.id.clone()),
    };
    assert_eq!(
        runtime
            .get_working_memory(&resource)
            .await
            .unwrap()
            .unwrap()
            .content,
        "shared"
    );
    assert!(
        runtime
            .get_working_memory(&thread_scope)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        completed.completed_output().unwrap()["scope"]["thread_id"],
        serde_json::Value::Null
    );
}

#[tokio::test]
async fn changing_host_target_cannot_replace_waiting_definition() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("target-version.sqlite");
    let runtime = Runtime::open(&db, registry(true)).await.unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "target-version",
            &thread.id,
            Target::new(TargetKind::Workflow, "memory"),
            json!({"expected_revision":0,"content":"pending approval"}),
        ))
        .await
        .unwrap();
    let waiting = until(&runtime, &run.id, RunStatus::Suspended).await;
    assert_eq!(waiting.pending_approvals.len(), 1);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    let mut changed = Registry::new();
    changed
        .register_working_memory_tool(WorkingMemoryTarget::Resource, true)
        .unwrap();
    changed
        .register_workflow(Workflow::new(
            "memory",
            "1",
            WorkflowNode::tool("update", "ruza_memory_update"),
        ))
        .unwrap();
    assert!(matches!(
        Runtime::open(&db, changed).await,
        Err(ruza::Error::Conflict(_))
    ));
}
