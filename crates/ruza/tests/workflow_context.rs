#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::{Registry, RunStatus, Runtime, StartRun, Target, TargetKind, Workflow, WorkflowNode};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

type Observed = Arc<Mutex<Vec<(String, String, String, String, Value)>>>;

fn registry(observed: Observed) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<String, String, _>("capture", "1", true, move |context, input| {
            observed.lock().unwrap().push((
                context.tool_call_id().into(),
                context.run_id().into(),
                context.thread_id().into(),
                context.resource_id().into(),
                context.request_context().clone(),
            ));
            Ok(input)
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "context",
            "1",
            WorkflowNode::tool("capture", "capture"),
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
async fn approved_tool_uses_frozen_private_context_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("context.sqlite");
    let observed: Observed = Arc::default();
    let runtime = Runtime::open(&db, registry(observed.clone()))
        .await
        .unwrap();
    let thread = runtime
        .create_thread(None, Some("resource-a".into()))
        .await
        .unwrap();
    let request = StartRun::new(
        "request",
        &thread.id,
        Target::new(TargetKind::Workflow, "context"),
        json!("input"),
    )
    .with_request_context(json!({"private":"context-secret"}));
    let run = runtime.start(request).await.unwrap();
    let waiting = until(&runtime, &run.id, RunStatus::Suspended).await;
    let approval = waiting.pending_approvals[0].clone();
    assert!(observed.lock().unwrap().is_empty());
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&db).await;
    let runtime = Runtime::open(&db, registry(observed.clone()))
        .await
        .unwrap();
    runtime
        .approve_tool_call(&approval.run_id, &approval.call_id)
        .await
        .unwrap();
    until(&runtime, &run.id, RunStatus::Success).await;
    let captured = observed.lock().unwrap().clone();
    assert_eq!(captured.len(), 1);
    assert_eq!(
        captured[0],
        (
            approval.call_id.to_string(),
            run.id.to_string(),
            thread.id.to_string(),
            thread.resource_id.clone(),
            json!({"private":"context-secret"})
        )
    );
    let events = runtime.events(&run.id, 0, 100).await.unwrap();
    assert!(
        !serde_json::to_string(&events)
            .unwrap()
            .contains("context-secret")
    );
}

#[tokio::test]
async fn retried_tool_keeps_logical_call_and_frozen_context() {
    let dir = tempfile::tempdir().unwrap();
    let captured: Observed = Arc::default();
    let observed = captured.clone();
    let mut registry = Registry::new();
    registry
        .register_tool::<String, String, _>("retry", "1", false, move |context, input| {
            let mut records = observed.lock().unwrap();
            records.push((
                context.tool_call_id().into(),
                context.run_id().into(),
                context.thread_id().into(),
                context.resource_id().into(),
                context.request_context().clone(),
            ));
            if records.len() == 1 {
                Err(ruza::Error::KnownToolFailure {
                    code: ruza::ErrorCode::custom("retry"),
                    message: "retryable".into(),
                    retryable: true,
                })
            } else {
                Ok(input)
            }
        })
        .unwrap();
    let mut node = WorkflowNode::tool("retry", "retry");
    if let WorkflowNode::Tool { retry, .. } = &mut node {
        retry.max_attempts = 2;
    }
    registry
        .register_workflow(Workflow::new("retry", "1", node))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("retry-context.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime
        .create_thread(None, Some("resource-b".into()))
        .await
        .unwrap();
    let run = runtime
        .start(
            StartRun::new(
                "retry",
                &thread.id,
                Target::new(TargetKind::Workflow, "retry"),
                json!("input"),
            )
            .with_request_context(json!({"private":"retry-secret"})),
        )
        .await
        .unwrap();
    until(&runtime, &run.id, RunStatus::Success).await;
    let records = captured.lock().unwrap().clone();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0], records[1]);
    assert_eq!(records[0].1, run.id);
    assert_eq!(records[0].2, thread.id);
    assert_eq!(records[0].3, "resource-b");
    assert_eq!(records[0].4, json!({"private":"retry-secret"}));
    let events = runtime.events(&run.id, 0, 100).await.unwrap();
    assert!(
        !serde_json::to_string(&events)
            .unwrap()
            .contains("retry-secret")
    );
}
