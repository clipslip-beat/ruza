#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::{
    ApprovalStatus, Registry, RunStatus, Runtime, StartRun, Target, TargetKind, Workflow,
    WorkflowNode,
};
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

fn registry(count: Arc<AtomicUsize>) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<String, String, _>("first", "1", false, move |_, input| {
            count.fetch_add(1, Ordering::SeqCst);
            Ok(input)
        })
        .unwrap();
    registry
        .register_tool::<String, String, _>("second", "1", true, |_, input| Ok(input))
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "flow".into(),
            version: "1".into(),
            root: WorkflowNode::Sequence {
                id: "root".into(),
                steps: vec![
                    WorkflowNode::Tool {
                        id: "a".into(),
                        tool_id: "first".into(),
                        retry: Default::default(),
                    },
                    WorkflowNode::Tool {
                        id: "b".into(),
                        tool_id: "second".into(),
                        retry: Default::default(),
                    },
                ],
            },
        })
        .unwrap();
    registry
}
async fn until(runtime: &Runtime, id: &ruza::RunId, status: RunStatus) -> ruza::Run {
    for _ in 0..1000 {
        let run = runtime.get_run(id).await.unwrap();
        if run.status == status {
            return run;
        }
        tokio::task::yield_now().await;
    }
    panic!("run did not reach expected status");
}
#[tokio::test]
async fn approval_survives_reopen_and_request_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("workspace.sqlite");
    let count = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(&db, registry(count.clone())).await.unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let request = StartRun {
        request_id: "request".into(),
        request_context: serde_json::json!({}),
        thread_id: thread.id.clone(),
        target: Target {
            kind: TargetKind::Workflow,
            version: None,
            id: "flow".into(),
        },
        input: json!("hello"),
        retrieval_refs: Vec::new(),
        context_window: Default::default(),
    };
    let run = runtime.start(request.clone()).await.unwrap();
    let waiting = until(&runtime, &run.id, RunStatus::Suspended).await;
    assert_eq!(count.load(Ordering::SeqCst), 1);
    assert_eq!(runtime.start(request).await.unwrap().id, run.id);
    let approval = waiting.pending_approvals.into_iter().next().unwrap();
    runtime
        .shutdown(std::time::Duration::from_secs(5))
        .await
        .unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&db).await;
    let runtime = Runtime::open(&db, registry(count.clone())).await.unwrap();
    let decided = runtime
        .approve_tool_call(&approval.run_id, &approval.call_id)
        .await
        .unwrap();
    assert_eq!(decided.status, ApprovalStatus::Approved);
    runtime
        .approve_tool_call(&approval.run_id, &approval.call_id)
        .await
        .unwrap();
    assert!(
        runtime
            .decline_tool_call(&approval.run_id, &approval.call_id, None)
            .await
            .is_err()
    );
    let completed = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(completed.output, Some(json!("hello")));
    assert_eq!(count.load(Ordering::SeqCst), 1);
    let score = runtime
        .score_exact(&run.id, "exact", json!("hello"))
        .await
        .unwrap();
    assert_eq!(score.value, 1.0);
    let events = runtime.events(&run.id, 0, 100).await.unwrap();
    assert_eq!(events.next_seq, completed.last_seq + 1);
    assert_eq!(events.events.last().unwrap().event_type, "ruza-score");
    assert!(
        events
            .events
            .windows(2)
            .all(|pair| pair[1].seq == pair[0].seq + 1)
    );
    let messages = runtime.messages(&thread.id).await.unwrap();
    assert_eq!(messages.len(), 2);
    assert!(messages.iter().all(|m| m.run_id == run.id));
}

#[tokio::test]
async fn late_tool_result_cannot_overwrite_resolution() {
    let dir = tempfile::tempdir().unwrap();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let observed = Arc::new(tokio::sync::Notify::new());
    let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut registry = Registry::new();
    let entered_tool = entered.clone();
    let release_tool = release.clone();
    let observed_tool = observed.clone();
    let cancelled_tool = cancelled.clone();
    registry
        .register_async_tool::<String, String, _, _>(
            "slow",
            "1",
            false,
            move |context, _: String| {
                let entered = entered_tool.clone();
                let release = release_tool.clone();
                let observed = observed_tool.clone();
                let cancelled = cancelled_tool.clone();
                async move {
                    entered.notify_one();
                    release.notified().await;
                    cancelled.store(context.is_cancelled(), Ordering::SeqCst);
                    observed.notify_one();
                    Ok("late".to_string())
                }
            },
        )
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "flow".into(),
            version: "1".into(),
            root: WorkflowNode::Sequence {
                id: "root".into(),
                steps: vec![WorkflowNode::Tool {
                    id: "a".into(),
                    tool_id: "slow".into(),
                    retry: Default::default(),
                }],
            },
        })
        .unwrap();
    let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun {
            request_id: "one".into(),
            request_context: serde_json::json!({}),
            thread_id: thread.id,
            target: Target {
                kind: TargetKind::Workflow,
                version: None,
                id: "flow".into(),
            },
            input: json!("start"),
            retrieval_refs: Vec::new(),
            context_window: Default::default(),
        })
        .await
        .unwrap();
    entered.notified().await;
    assert_eq!(
        runtime.cancel(&run.id).await.unwrap().status,
        RunStatus::OutcomeUnknown
    );
    let events = runtime.events(&run.id, 0, 100).await.unwrap();
    let call_id = &ruza::CallId::from(
        events
            .events
            .iter()
            .find(|e| e.event_type == "ruza-tool-outcome-unknown")
            .unwrap()
            .payload["tool_call_id"]
            .as_str()
            .unwrap(),
    );
    runtime
        .resolve(
            &run.id,
            call_id,
            ruza::Resolution::Completed {
                output: json!("confirmed"),
            },
        )
        .await
        .unwrap();
    let stopped = until(&runtime, &run.id, RunStatus::Canceled).await;
    release.notify_one();
    observed.notified().await;
    assert!(cancelled.load(Ordering::SeqCst));
    assert_eq!(stopped.output, None);
    let current = runtime.get_run(&run.id).await.unwrap();
    assert_eq!(current.status, RunStatus::Canceled);
    assert_eq!(current.output, None);
}

#[tokio::test]
async fn changed_definition_cannot_approve_and_future_cursor_is_invalid() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    let counter = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(&path, registry(counter.clone()))
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let request = StartRun {
        request_id: "change".into(),
        request_context: serde_json::json!({}),
        thread_id: thread.id,
        target: Target {
            kind: TargetKind::Workflow,
            version: None,
            id: "flow".into(),
        },
        input: json!("hello"),
        retrieval_refs: Vec::new(),
        context_window: Default::default(),
    };
    let run = runtime.start(request).await.unwrap();
    let run = until(&runtime, &run.id, RunStatus::Suspended).await;
    // The driver may still commit events after the snapshot that showed `Suspended`, so use a
    // cursor far beyond anything this run can have written.
    assert!(matches!(
        runtime.events(&run.id, run.last_seq + 10_000, 10).await,
        Err(ruza::Error::Invalid(_))
    ));
    let approval = run.pending_approvals.into_iter().next().unwrap();
    assert_eq!(approval.status, ApprovalStatus::Pending);
    runtime
        .shutdown(std::time::Duration::from_secs(5))
        .await
        .unwrap();
    drop(runtime);
    // Change the version of the approved tool and verify that a reopen cannot consume the old approval.
    let changed = {
        let mut r = Registry::new();
        r.register_tool::<String, String, _>("first", "1", false, |_, value| Ok(value))
            .unwrap();
        r.register_tool::<String, String, _>("second", "2", true, |_, value| Ok(value))
            .unwrap();
        r.register_workflow(Workflow {
            state: None,
            id: "flow".into(),
            version: "1".into(),
            root: WorkflowNode::Sequence {
                id: "root".into(),
                steps: vec![
                    WorkflowNode::Tool {
                        id: "a".into(),
                        tool_id: "first".into(),
                        retry: Default::default(),
                    },
                    WorkflowNode::Tool {
                        id: "b".into(),
                        tool_id: "second".into(),
                        retry: Default::default(),
                    },
                ],
            },
        })
        .unwrap();
        r
    };
    assert!(matches!(
        Runtime::open(&path, changed).await,
        Err(ruza::Error::Conflict(_))
    ));
}

#[cfg(unix)]
#[tokio::test]
async fn workspace_lock_covers_symlink_alias() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    let alias = dir.path().join("alias.sqlite");
    let first = Runtime::open(&path, Registry::new()).await.unwrap();
    std::os::unix::fs::symlink(&path, &alias).unwrap();
    assert!(matches!(
        Runtime::open(&alias, Registry::new()).await,
        Err(ruza::Error::Conflict(_))
    ));
    drop(first);
    workspace_support::wait_for_release(&alias).await;
    Runtime::open(&alias, Registry::new()).await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn workspace_rejects_hardlink_alias() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    let alias = dir.path().join("alias.sqlite");
    let runtime = Runtime::open(&path, Registry::new()).await.unwrap();
    std::fs::hard_link(&path, &alias).unwrap();
    assert!(matches!(
        Runtime::open(&alias, Registry::new()).await,
        Err(ruza::Error::Conflict(_))
    ));
    drop(runtime);
    assert!(matches!(
        Runtime::open(&path, Registry::new()).await,
        Err(ruza::Error::Conflict(_))
    ));
}

#[tokio::test]
async fn shutdown_wakes_tool_and_preserves_unknown_effect() {
    let dir = tempfile::tempdir().unwrap();
    let entered = Arc::new(tokio::sync::Notify::new());
    let entered_tool = entered.clone();
    let mut registry = Registry::new();
    registry
        .register_async_tool::<String, String, _, _>(
            "waiting",
            "1",
            false,
            move |context, _: String| {
                let entered = entered_tool.clone();
                async move {
                    entered.notify_one();
                    context.cancelled().await;
                    assert!(context.is_cancelled());
                    Err(ruza::Error::Internal(
                        "outcome could not be confirmed after cancellation".into(),
                    ))
                }
            },
        )
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "flow".into(),
            version: "1".into(),
            root: WorkflowNode::Sequence {
                id: "root".into(),
                steps: vec![WorkflowNode::Tool {
                    id: "a".into(),
                    tool_id: "waiting".into(),
                    retry: Default::default(),
                }],
            },
        })
        .unwrap();
    let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let request = StartRun {
        request_id: "shutdown".into(),
        request_context: serde_json::json!({}),
        thread_id: thread.id,
        target: Target {
            kind: TargetKind::Workflow,
            version: None,
            id: "flow".into(),
        },
        input: json!("input"),
        retrieval_refs: Vec::new(),
        context_window: Default::default(),
    };
    let run = runtime.start(request.clone()).await.unwrap();
    entered.notified().await;
    runtime
        .shutdown(std::time::Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(
        runtime.get_run(&run.id).await.unwrap().status,
        RunStatus::OutcomeUnknown
    );
    assert!(matches!(
        runtime.start(request).await,
        Err(ruza::Error::ShuttingDown)
    ));
}

#[tokio::test]
async fn shutdown_timeout_keeps_unresponsive_effect_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let started_tool = entered.clone();
    let release_tool = release.clone();
    let mut registry = Registry::new();
    registry
        .register_async_tool::<String, String, _, _>("slow", "1", false, move |_, _: String| {
            let entered = started_tool.clone();
            let release = release_tool.clone();
            async move {
                entered.notify_one();
                release.notified().await;
                Ok("late".into())
            }
        })
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "flow".into(),
            version: "1".into(),
            root: WorkflowNode::Sequence {
                id: "root".into(),
                steps: vec![WorkflowNode::Tool {
                    id: "a".into(),
                    tool_id: "slow".into(),
                    retry: Default::default(),
                }],
            },
        })
        .unwrap();
    let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun {
            request_id: "timeout".into(),
            request_context: serde_json::json!({}),
            thread_id: thread.id,
            target: Target {
                kind: TargetKind::Workflow,
                version: None,
                id: "flow".into(),
            },
            input: json!("input"),
            retrieval_refs: Vec::new(),
            context_window: Default::default(),
        })
        .await
        .unwrap();
    entered.notified().await;
    assert!(
        runtime
            .shutdown(std::time::Duration::from_millis(30))
            .await
            .is_err()
    );
    assert_eq!(
        runtime.get_run(&run.id).await.unwrap().status,
        RunStatus::OutcomeUnknown
    );
    release.notify_one();
    runtime
        .shutdown(std::time::Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(
        runtime.get_run(&run.id).await.unwrap().status,
        RunStatus::OutcomeUnknown
    );
}
