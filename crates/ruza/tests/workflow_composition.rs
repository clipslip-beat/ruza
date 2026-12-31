#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::{Registry, RunStatus, Runtime, StartRun, Target, TargetKind, Workflow, WorkflowNode};
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

fn tool(id: &str, tool_id: &str) -> WorkflowNode {
    WorkflowNode::Tool {
        id: id.into(),
        tool_id: tool_id.into(),
        retry: Default::default(),
    }
}

#[tokio::test]
async fn invalid_conditions_stop_and_drain_running_siblings_without_false_unknown() {
    for kind in ["branch", "dountil", "dowhile"] {
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let completed = Arc::new(AtomicUsize::new(0));
        let mut registry = Registry::new();
        let condition_barrier = barrier.clone();
        registry
            .register_async_tool::<i64, String, _, _>("condition", "1", false, move |_, _| {
                let barrier = condition_barrier.clone();
                async move {
                    barrier.wait().await;
                    Ok("invalid boolean".into())
                }
            })
            .unwrap();
        registry
            .register_tool::<i64, i64, _>("identity", "1", false, |_, value| Ok(value))
            .unwrap();
        let sibling_completed = completed.clone();
        registry
            .register_async_tool::<i64, i64, _, _>("sibling", "1", false, move |context, value| {
                let barrier = barrier.clone();
                let completed = sibling_completed.clone();
                async move {
                    barrier.wait().await;
                    context.cancelled().await;
                    completed.fetch_add(1, Ordering::SeqCst);
                    Ok(value)
                }
            })
            .unwrap();
        let condition = tool("condition", "condition");
        let invalid = match kind {
            "branch" => WorkflowNode::Branch {
                id: "invalid".into(),
                predicate: Box::new(condition),
                on_true: Box::new(tool("yes", "identity")),
                on_false: Box::new(tool("no", "identity")),
            },
            "dountil" => WorkflowNode::dountil("invalid", tool("body", "identity"), condition, 2),
            _ => WorkflowNode::dowhile("invalid", tool("body", "identity"), condition, 2),
        };
        registry
            .register_workflow(Workflow::new(
                "invalid-condition",
                "1",
                WorkflowNode::Parallel {
                    id: "root".into(),
                    branches: vec![invalid, tool("sibling", "sibling")],
                    max_concurrency: 2,
                },
            ))
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                kind,
                thread.id,
                Target::new(TargetKind::Workflow, "invalid-condition"),
                json!(1),
            ))
            .await
            .unwrap();
        let failed = until(&runtime, &run.id, RunStatus::Failed).await;
        assert_eq!(failed.error.unwrap().code, ruza::ErrorCode::WorkflowFailed);
        assert_eq!(completed.load(Ordering::SeqCst), 1, "{kind}");
        let sibling = runtime
            .nodes(&run.id)
            .await
            .unwrap()
            .into_iter()
            .find(|node| node.key.node_path == ["root", "sibling"])
            .unwrap();
        assert_eq!(sibling.status, ruza::NodeStatus::Success, "{kind}");
        assert_eq!(sibling.output, Some(json!(1)));
        assert!(
            runtime
                .events(&run.id, 0, 100)
                .await
                .unwrap()
                .events
                .iter()
                .all(|event| { event.event_type != "ruza-tool-outcome-unknown" }),
            "{kind} must not mark known output as unknown"
        );
        runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    }
}

fn registry(decisions: Arc<AtomicUsize>, wrong_branch: Arc<AtomicUsize>) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<i64, bool, _>("predicate", "1", false, move |_, value| {
            decisions.fetch_add(1, Ordering::SeqCst);
            Ok(value > 0)
        })
        .unwrap();
    registry
        .register_tool::<i64, i64, _>("approved", "1", true, |_, value| Ok(value + 1))
        .unwrap();
    registry
        .register_tool::<i64, i64, _>("wrong", "1", false, move |_, value| {
            wrong_branch.fetch_add(1, Ordering::SeqCst);
            Ok(value)
        })
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "branch".into(),
            version: "1".into(),
            root: WorkflowNode::Branch {
                id: "root".into(),
                predicate: Box::new(tool("condition", "predicate")),
                on_true: Box::new(tool("yes", "approved")),
                on_false: Box::new(tool("no", "wrong")),
            },
        })
        .unwrap();
    registry
}

async fn until(runtime: &Runtime, id: &ruza::RunId, expected: RunStatus) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == expected {
                return run;
            }
            assert!(
                !matches!(
                    run.status,
                    RunStatus::Failed | RunStatus::Canceled | RunStatus::OutcomeUnknown
                ),
                "unexpected run state: {run:?}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn branch_decision_survives_cold_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("workspace.sqlite");
    let decisions = Arc::new(AtomicUsize::new(0));
    let wrong = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(&db, registry(decisions.clone(), wrong.clone()))
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun {
            request_id: "branch-request".into(),
            request_context: serde_json::json!({}),
            thread_id: thread.id,
            target: Target {
                kind: TargetKind::Workflow,
                version: None,
                id: "branch".into(),
            },
            input: json!(1),
            retrieval_refs: Vec::new(),
            context_window: Default::default(),
        })
        .await
        .unwrap();
    let waiting = until(&runtime, &run.id, RunStatus::Suspended).await;
    let approval = waiting.pending_approvals.into_iter().next().unwrap();
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&db).await;
    let runtime = Runtime::open(&db, registry(decisions.clone(), wrong.clone()))
        .await
        .unwrap();
    runtime
        .approve_tool_call(&approval.run_id, &approval.call_id)
        .await
        .unwrap();
    let completed = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(completed.output, Some(json!(2)));
    assert_eq!(decisions.load(Ordering::SeqCst), 1);
    assert_eq!(wrong.load(Ordering::SeqCst), 0);
}

fn loop_registry(count: Arc<AtomicUsize>) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<i64, i64, _>("increment", "1", false, move |_, value| {
            count.fetch_add(1, Ordering::SeqCst);
            Ok(value + 1)
        })
        .unwrap();
    registry
        .register_tool::<i64, bool, _>("done", "1", true, |_, value| Ok(value >= 2))
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "loop".into(),
            version: "1".into(),
            root: WorkflowNode::DoUntil {
                id: "root".into(),
                body: Box::new(tool("body", "increment")),
                condition: Box::new(tool("condition", "done")),
                max_iterations: 3,
            },
        })
        .unwrap();
    registry
}

#[tokio::test]
async fn repeat_iteration_checkpoint_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("loop.sqlite");
    let count = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(&db, loop_registry(count.clone()))
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun {
            request_id: "loop-request".into(),
            request_context: serde_json::json!({}),
            thread_id: thread.id,
            target: Target {
                kind: TargetKind::Workflow,
                id: "loop".into(),
                version: None,
            },
            input: json!(0),
            retrieval_refs: Vec::new(),
            context_window: Default::default(),
        })
        .await
        .unwrap();
    let first = until(&runtime, &run.id, RunStatus::Suspended).await;
    runtime
        .approve_tool_call(&first.id, &first.pending_approvals[0].call_id)
        .await
        .unwrap();
    let second = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = runtime.get_run(&run.id).await.unwrap();
            if current.status == RunStatus::Suspended
                && current
                    .pending_approvals
                    .first()
                    .is_some_and(|approval| approval.id != first.pending_approvals[0].id)
            {
                break current;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 2);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&db).await;
    let runtime = Runtime::open(&db, loop_registry(count.clone()))
        .await
        .unwrap();
    runtime
        .approve_tool_call(&second.id, &second.pending_approvals[0].call_id)
        .await
        .unwrap();
    let completed = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(completed.output, Some(json!(2)));
    assert_eq!(count.load(Ordering::SeqCst), 2);
    let options = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&db)
        .read_only(true);
    let pool = sqlx::SqlitePool::connect_with(options).await.unwrap();
    let attempts: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM tool_attempts WHERE status='completed'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(attempts, 4);
}

#[tokio::test]
async fn repeat_limit_fails_without_extra_execution() {
    let dir = tempfile::tempdir().unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    let calls = count.clone();
    registry
        .register_tool::<i64, i64, _>("increment", "1", false, move |_, value| {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(value + 1)
        })
        .unwrap();
    registry
        .register_tool::<i64, bool, _>("never", "1", false, |_, _| Ok(false))
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "bounded".into(),
            version: "1".into(),
            root: WorkflowNode::DoUntil {
                id: "root".into(),
                body: Box::new(tool("body", "increment")),
                condition: Box::new(tool("condition", "never")),
                max_iterations: 2,
            },
        })
        .unwrap();
    let runtime = Runtime::open(dir.path().join("limit.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun {
            request_id: "limit-request".into(),
            request_context: serde_json::json!({}),
            thread_id: thread.id,
            target: Target {
                kind: TargetKind::Workflow,
                id: "bounded".into(),
                version: None,
            },
            input: json!(0),
            retrieval_refs: Vec::new(),
            context_window: Default::default(),
        })
        .await
        .unwrap();
    let failed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = runtime.get_run(&run.id).await.unwrap();
            if current.status == RunStatus::Failed {
                break current;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 2);
    assert_eq!(failed.error.unwrap().code, ruza::ErrorCode::WorkflowFailed);
}

fn nested_registry(count: Arc<AtomicUsize>) -> Registry {
    nested_registry_variant(count, false)
}

fn nested_registry_variant(count: Arc<AtomicUsize>, changed: bool) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<i64, i64, _>("before", "1", false, move |_, value| {
            count.fetch_add(1, Ordering::SeqCst);
            Ok(value + 1)
        })
        .unwrap();
    registry
        .register_tool::<i64, i64, _>("confirm", "1", true, |_, value| Ok(value + 1))
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "child".into(),
            version: "1".into(),
            root: WorkflowNode::Sequence {
                id: if changed {
                    "changed-root"
                } else {
                    "child-root"
                }
                .into(),
                steps: vec![tool("before", "before"), tool("confirm", "confirm")],
            },
        })
        .unwrap();
    registry
        .register_workflow(Workflow {
            state: None,
            id: "parent".into(),
            version: "1".into(),
            root: WorkflowNode::Sequence {
                id: "root".into(),
                steps: vec![WorkflowNode::Workflow {
                    id: "child-call".into(),
                    workflow_id: "child".into(),
                    version: "1".into(),
                }],
            },
        })
        .unwrap();
    registry
}

#[tokio::test]
async fn nested_workflow_resumes_without_repeating_child() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("nested.sqlite");
    let count = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(&db, nested_registry(count.clone()))
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun {
            request_id: "nested-request".into(),
            request_context: serde_json::json!({}),
            thread_id: thread.id,
            target: Target {
                kind: TargetKind::Workflow,
                id: "parent".into(),
                version: None,
            },
            input: json!(0),
            retrieval_refs: Vec::new(),
            context_window: Default::default(),
        })
        .await
        .unwrap();
    let waiting = until(&runtime, &run.id, RunStatus::Suspended).await;
    let approval = waiting.pending_approvals[0].call_id.clone();
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&db).await;
    let runtime = Runtime::open(&db, nested_registry(count.clone()))
        .await
        .unwrap();
    runtime.approve_tool_call(&run.id, &approval).await.unwrap();
    let completed = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(completed.output, Some(json!(2)));
    assert_eq!(count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn changed_nested_definition_cannot_resume() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("changed.sqlite");
    let count = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(&db, nested_registry(count.clone()))
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun {
            request_id: "changed-child".into(),
            request_context: serde_json::json!({}),
            thread_id: thread.id,
            target: Target {
                kind: TargetKind::Workflow,
                id: "parent".into(),
                version: None,
            },
            input: json!(0),
            retrieval_refs: Vec::new(),
            context_window: Default::default(),
        })
        .await
        .unwrap();
    let waiting = until(&runtime, &run.id, RunStatus::Suspended).await;
    assert_eq!(waiting.pending_approvals.len(), 1);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    assert!(matches!(
        Runtime::open(&db, nested_registry_variant(count.clone(), true)).await,
        Err(ruza::Error::Conflict(_))
    ));
    assert_eq!(count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn dispatched_tool_timeout_is_unknown_and_not_retried() {
    let dir = tempfile::tempdir().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let mut registry = Registry::new();
    registry
        .register_async_tool::<i64, i64, _, _>("slow", "1", false, move |_, value| {
            let calls = observed.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_secs(1)).await;
                Ok(value)
            }
        })
        .unwrap();
    let mut root = tool("slow", "slow");
    if let WorkflowNode::Tool { retry, .. } = &mut root {
        retry.timeout_ms = Some(10);
        retry.max_attempts = 2;
    }
    registry
        .register_workflow(Workflow {
            state: None,
            id: "timeout".into(),
            version: "1".into(),
            root,
        })
        .unwrap();
    let runtime = Runtime::open(dir.path().join("timeout.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun {
            request_id: "timeout-request".into(),
            request_context: serde_json::json!({}),
            thread_id: thread.id,
            target: Target {
                kind: TargetKind::Workflow,
                id: "timeout".into(),
                version: None,
            },
            input: json!(1),
            retrieval_refs: Vec::new(),
            context_window: Default::default(),
        })
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = runtime.get_run(&run.id).await.unwrap();
            if current.status == RunStatus::OutcomeUnknown {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn known_failure_retries_with_stable_call_and_new_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("retry.sqlite");
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let mut registry = Registry::new();
    registry
        .register_tool::<i64, i64, _>("retry", "1", false, move |_, value| {
            if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(ruza::Error::KnownToolFailure {
                    code: ruza::ErrorCode::custom("temporary"),
                    message: "retry later".into(),
                    retryable: true,
                })
            } else {
                Ok(value + 1)
            }
        })
        .unwrap();
    let mut root = tool("retry", "retry");
    if let WorkflowNode::Tool { retry, .. } = &mut root {
        retry.max_attempts = 2;
        retry.backoff_ms = 10;
    }
    registry
        .register_workflow(Workflow {
            state: None,
            id: "retry".into(),
            version: "1".into(),
            root,
        })
        .unwrap();
    let runtime = Runtime::open(&db, registry).await.unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun {
            request_id: "retry-request".into(),
            request_context: serde_json::json!({}),
            thread_id: thread.id,
            target: Target {
                kind: TargetKind::Workflow,
                id: "retry".into(),
                version: None,
            },
            input: json!(1),
            retrieval_refs: Vec::new(),
            context_window: Default::default(),
        })
        .await
        .unwrap();
    let completed = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(completed.output, Some(json!(2)));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let options = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&db)
        .read_only(true);
    let pool = sqlx::SqlitePool::connect_with(options).await.unwrap();
    let count: (i64, i64) =
        sqlx::query_as("SELECT COUNT(*),COUNT(DISTINCT call_id) FROM tool_attempts")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(count, (2, 1));
}

fn retry_registry(calls: Arc<AtomicUsize>, retryable: bool) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<i64, i64, _>("retry", "1", false, move |_, value| {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(ruza::Error::KnownToolFailure {
                    code: ruza::ErrorCode::custom("temporary"),
                    message: "retry later".into(),
                    retryable,
                })
            } else {
                Ok(value + 1)
            }
        })
        .unwrap();
    let mut root = tool("retry", "retry");
    if let WorkflowNode::Tool { retry, .. } = &mut root {
        retry.max_attempts = 2;
        retry.backoff_ms = 500;
    }
    registry
        .register_workflow(Workflow {
            state: None,
            id: "retry".into(),
            version: "1".into(),
            root,
        })
        .unwrap();
    registry
}

#[tokio::test]
async fn retry_deadline_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("retry-reopen.sqlite");
    let calls = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(&db, retry_registry(calls.clone(), true))
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun {
            request_id: "retry-reopen".into(),
            request_context: serde_json::json!({}),
            thread_id: thread.id,
            target: Target {
                kind: TargetKind::Workflow,
                id: "retry".into(),
                version: None,
            },
            input: json!(1),
            retrieval_refs: Vec::new(),
            context_window: Default::default(),
        })
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let events = runtime.events(&run.id, 0, 100).await.unwrap();
            if events
                .events
                .iter()
                .any(|event| event.event_type == "tool-error")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&db).await;
    let runtime = Runtime::open(&db, retry_registry(calls.clone(), true))
        .await
        .unwrap();
    let completed = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(completed.output, Some(json!(2)));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn known_nonretryable_failure_stops_without_retry() {
    let dir = tempfile::tempdir().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(
        dir.path().join("failure.sqlite"),
        retry_registry(calls.clone(), false),
    )
    .await
    .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun {
            request_id: "no-retry".into(),
            request_context: serde_json::json!({}),
            thread_id: thread.id,
            target: Target {
                kind: TargetKind::Workflow,
                id: "retry".into(),
                version: None,
            },
            input: json!(1),
            retrieval_refs: Vec::new(),
            context_window: Default::default(),
        })
        .await
        .unwrap();
    let failed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = runtime.get_run(&run.id).await.unwrap();
            if current.status == RunStatus::Failed {
                break current;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        failed.error.unwrap().code,
        ruza::ErrorCode::custom("temporary")
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn explicit_workflow_version_uses_bound_tool_version() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_tool::<i64, i64, _>("transform", "1", false, |_, value| Ok(value + 1))
        .unwrap();
    registry
        .set_current_definition(&ruza::DefinitionRef {
            kind: ruza::DefinitionKind::Tool,
            id: "transform".into(),
            version: "1".into(),
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new("versioned", "1", tool("step", "transform")))
        .unwrap();
    registry
        .register_tool::<i64, i64, _>("transform", "2", false, |_, value| Ok(value + 10))
        .unwrap();
    registry
        .set_current_definition(&ruza::DefinitionRef {
            kind: ruza::DefinitionKind::Tool,
            id: "transform".into(),
            version: "2".into(),
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new("versioned", "2", tool("step", "transform")))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("versions.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun {
            request_id: "version-one".into(),
            request_context: serde_json::json!({}),
            thread_id: thread.id,
            target: Target {
                kind: TargetKind::Workflow,
                id: "versioned".into(),
                version: Some("1".into()),
            },
            input: json!(1),
            retrieval_refs: Vec::new(),
            context_window: Default::default(),
        })
        .await
        .unwrap();
    let completed = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(completed.output, Some(json!(2)));
    assert_eq!(completed.target.version.as_deref(), Some("1"));
}

#[tokio::test]
async fn invalid_intermediate_input_fails_before_tool_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let called = count.clone();
    let mut registry = Registry::new();
    registry
        .register_tool::<i64, String, _>("stringify", "1", false, |_, n| Ok(n.to_string()))
        .unwrap();
    registry
        .register_tool::<i64, i64, _>("integer", "1", true, move |_, n| {
            called.fetch_add(1, Ordering::SeqCst);
            Ok(n)
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "invalid",
            "1",
            WorkflowNode::sequence("root", vec![tool("a", "stringify"), tool("b", "integer")]),
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("invalid.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun {
            request_id: "invalid-input".into(),
            request_context: serde_json::json!({}),
            thread_id: thread.id,
            target: Target {
                kind: TargetKind::Workflow,
                id: "invalid".into(),
                version: None,
            },
            input: json!(1),
            retrieval_refs: Vec::new(),
            context_window: Default::default(),
        })
        .await
        .unwrap();
    let failed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = runtime.get_run(&run.id).await.unwrap();
            if current.status == RunStatus::Failed {
                break current;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        failed.error.unwrap().code,
        ruza::ErrorCode::InvalidToolInput
    );
    assert!(failed.pending_approvals.is_empty());
    assert_eq!(count.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn parallel_branches_execute_together_and_join_by_id() {
    let dir = tempfile::tempdir().unwrap();
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let mut registry = Registry::new();
    for id in ["left", "right"] {
        let barrier = barrier.clone();
        let name = id.to_string();
        registry
            .register_async_tool::<i64, String, _, _>(id, "1", false, move |_, _| {
                let barrier = barrier.clone();
                let name = name.clone();
                async move {
                    barrier.wait().await;
                    Ok(name)
                }
            })
            .unwrap();
    }
    registry
        .register_workflow(Workflow::new(
            "parallel",
            "1",
            WorkflowNode::Parallel {
                id: "root".into(),
                branches: vec![tool("left", "left"), tool("right", "right")],
                max_concurrency: 2,
            },
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("parallel.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun {
            request_id: "parallel".into(),
            request_context: serde_json::json!({}),
            thread_id: thread.id,
            target: Target {
                kind: TargetKind::Workflow,
                id: "parallel".into(),
                version: None,
            },
            input: json!(1),
            retrieval_refs: Vec::new(),
            context_window: Default::default(),
        })
        .await
        .unwrap();
    let completed = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(
        completed.output,
        Some(json!({"left":"left","right":"right"}))
    );
    let events = runtime.events(&run.id, 0, 100).await.unwrap();
    assert!(
        events
            .events
            .windows(2)
            .all(|pair| pair[1].seq == pair[0].seq + 1)
    );
    assert_eq!(events.events.last().unwrap().seq, completed.last_seq);
}

#[tokio::test]
async fn parallel_approvals_are_visible_and_independent() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    for id in ["left", "right"] {
        registry
            .register_tool::<i64, i64, _>(id, "1", true, |_, value| Ok(value + 1))
            .unwrap();
    }
    registry
        .register_workflow(Workflow::new(
            "parallel-approval",
            "1",
            WorkflowNode::Parallel {
                id: "root".into(),
                branches: vec![tool("left", "left"), tool("right", "right")],
                max_concurrency: 1,
            },
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("approvals.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun {
            request_id: "parallel-approvals".into(),
            request_context: serde_json::json!({}),
            thread_id: thread.id,
            target: Target {
                kind: TargetKind::Workflow,
                id: "parallel-approval".into(),
                version: None,
            },
            input: json!(1),
            retrieval_refs: Vec::new(),
            context_window: Default::default(),
        })
        .await
        .unwrap();
    let waiting = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = runtime.get_run(&run.id).await.unwrap();
            if current.pending_approvals.len() == 2 {
                break current;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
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
    let completed = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(completed.output, Some(json!({"left":2,"right":2})));
}

#[tokio::test]
async fn nested_parallel_obeys_ancestor_limit() {
    let dir = tempfile::tempdir().unwrap();
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    for id in ["a", "b", "c"] {
        let active = active.clone();
        let peak = peak.clone();
        registry
            .register_async_tool::<i64, i64, _, _>(id, "1", false, move |_, value| {
                let active = active.clone();
                let peak = peak.clone();
                async move {
                    let current = active.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(current, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    active.fetch_sub(1, Ordering::SeqCst);
                    Ok(value)
                }
            })
            .unwrap();
    }
    registry
        .register_workflow(Workflow::new(
            "nested-parallel",
            "1",
            WorkflowNode::Parallel {
                id: "root".into(),
                max_concurrency: 1,
                branches: vec![
                    WorkflowNode::Parallel {
                        id: "inner".into(),
                        max_concurrency: 2,
                        branches: vec![tool("a", "a"), tool("b", "b")],
                    },
                    tool("c", "c"),
                ],
            },
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("nested-parallel.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "nested-parallel",
            thread.id,
            Target {
                kind: TargetKind::Workflow,
                id: "nested-parallel".into(),
                version: None,
            },
            json!(1),
        ))
        .await
        .unwrap();
    let completed = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(completed.output, Some(json!({"inner":{"a":1,"b":1},"c":1})));
    assert_eq!(peak.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn parallel_failure_stops_new_work_and_settles_started_sibling() {
    let dir = tempfile::tempdir().unwrap();
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let finished = Arc::new(AtomicUsize::new(0));
    let skipped = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    let first = barrier.clone();
    registry
        .register_async_tool::<i64, i64, _, _>("failure", "1", false, move |_, _| {
            let barrier = first.clone();
            async move {
                barrier.wait().await;
                Err(ruza::Error::KnownToolFailure {
                    code: ruza::ErrorCode::custom("known"),
                    message: "known failure".into(),
                    retryable: false,
                })
            }
        })
        .unwrap();
    let second = barrier.clone();
    let finished_tool = finished.clone();
    registry
        .register_async_tool::<i64, i64, _, _>("running", "1", false, move |context, value| {
            let barrier = second.clone();
            let finished = finished_tool.clone();
            async move {
                barrier.wait().await;
                context.cancelled().await;
                finished.fetch_add(1, Ordering::SeqCst);
                Ok(value)
            }
        })
        .unwrap();
    let skipped_tool = skipped.clone();
    registry
        .register_tool::<i64, i64, _>("skipped", "1", false, move |_, value| {
            skipped_tool.fetch_add(1, Ordering::SeqCst);
            Ok(value)
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "failure",
            "1",
            WorkflowNode::Parallel {
                id: "root".into(),
                max_concurrency: 2,
                branches: vec![
                    tool("a", "failure"),
                    tool("b", "running"),
                    tool("c", "skipped"),
                ],
            },
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("failure-parallel.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "failure-parallel",
            thread.id,
            Target {
                kind: TargetKind::Workflow,
                id: "failure".into(),
                version: None,
            },
            json!(1),
        ))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = runtime.get_run(&run.id).await.unwrap();
            if current.status == RunStatus::Failed {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(finished.load(Ordering::SeqCst), 1);
    assert_eq!(skipped.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn parallel_unknown_pauses_new_work_but_drains_sibling() {
    let dir = tempfile::tempdir().unwrap();
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let finished = Arc::new(AtomicUsize::new(0));
    let later = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    let first = barrier.clone();
    registry
        .register_async_tool::<i64, i64, _, _>("unknown", "1", false, move |_, _| {
            let barrier = first.clone();
            async move {
                barrier.wait().await;
                Err(ruza::Error::Internal("effect unknown".into()))
            }
        })
        .unwrap();
    let second = barrier.clone();
    let done = finished.clone();
    registry
        .register_async_tool::<i64, i64, _, _>("sibling", "1", false, move |_, value| {
            let barrier = second.clone();
            let done = done.clone();
            async move {
                barrier.wait().await;
                tokio::time::sleep(Duration::from_millis(50)).await;
                done.fetch_add(1, Ordering::SeqCst);
                Ok(value + 1)
            }
        })
        .unwrap();
    let later_tool = later.clone();
    registry
        .register_tool::<i64, i64, _>("later", "1", false, move |_, value| {
            later_tool.fetch_add(1, Ordering::SeqCst);
            Ok(value + 2)
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "unknown-parallel",
            "1",
            WorkflowNode::Parallel {
                id: "root".into(),
                max_concurrency: 2,
                branches: vec![
                    tool("a", "unknown"),
                    tool("b", "sibling"),
                    tool("c", "later"),
                ],
            },
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("unknown-parallel.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "unknown-parallel",
            thread.id,
            Target {
                kind: TargetKind::Workflow,
                id: "unknown-parallel".into(),
                version: None,
            },
            json!(1),
        ))
        .await
        .unwrap();
    let call_id = ruza::CallId::from(
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let current = runtime.get_run(&run.id).await.unwrap();
                let events = runtime.events(&run.id, 0, 100).await.unwrap();
                if current.status == RunStatus::OutcomeUnknown
                    && finished.load(Ordering::SeqCst) == 1
                    && let Some(event) = events
                        .events
                        .iter()
                        .find(|event| event.event_type == "ruza-tool-outcome-unknown")
                {
                    break event.payload["tool_call_id"].as_str().unwrap().to_string();
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap(),
    );
    assert_eq!(later.load(Ordering::SeqCst), 0);
    runtime
        .resolve(
            &run.id,
            &call_id,
            ruza::Resolution::Completed { output: json!(1) },
        )
        .await
        .unwrap();
    let completed = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(completed.output, Some(json!({"a":1,"b":2,"c":3})));
    assert_eq!(later.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn parallel_stop_survives_unknown_resolution() {
    let dir = tempfile::tempdir().unwrap();
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let skipped = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    let first = barrier.clone();
    registry
        .register_async_tool::<i64, i64, _, _>("failure", "1", false, move |_, _| {
            let barrier = first.clone();
            async move {
                barrier.wait().await;
                Err(ruza::Error::KnownToolFailure {
                    code: ruza::ErrorCode::custom("stop"),
                    message: "stop".into(),
                    retryable: false,
                })
            }
        })
        .unwrap();
    let second = barrier.clone();
    registry
        .register_async_tool::<i64, i64, _, _>("unknown", "1", false, move |context, _| {
            let barrier = second.clone();
            async move {
                barrier.wait().await;
                context.cancelled().await;
                Err(ruza::Error::Internal("effect unknown".into()))
            }
        })
        .unwrap();
    let third = skipped.clone();
    registry
        .register_tool::<i64, i64, _>("skipped", "1", false, move |_, n| {
            third.fetch_add(1, Ordering::SeqCst);
            Ok(n)
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "stop-unknown",
            "1",
            WorkflowNode::Parallel {
                id: "root".into(),
                max_concurrency: 2,
                branches: vec![
                    tool("a", "failure"),
                    tool("b", "unknown"),
                    tool("c", "skipped"),
                ],
            },
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("stop-unknown.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "stop-unknown",
            thread.id,
            Target {
                kind: TargetKind::Workflow,
                id: "stop-unknown".into(),
                version: None,
            },
            json!(1),
        ))
        .await
        .unwrap();
    let call_id = ruza::CallId::from(
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let current = runtime.get_run(&run.id).await.unwrap();
                let events = runtime.events(&run.id, 0, 100).await.unwrap();
                if current.status == RunStatus::OutcomeUnknown
                    && let Some(event) = events
                        .events
                        .iter()
                        .find(|event| event.event_type == "ruza-tool-outcome-unknown")
                {
                    break event.payload["tool_call_id"].as_str().unwrap().to_string();
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap(),
    );
    runtime
        .resolve(
            &run.id,
            &call_id,
            ruza::Resolution::Completed { output: json!(1) },
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = runtime.get_run(&run.id).await.unwrap();
            if current.status == RunStatus::Failed {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(skipped.load(Ordering::SeqCst), 0);
}

fn parallel_approval_registry() -> Registry {
    let mut registry = Registry::new();
    for id in ["left", "right"] {
        registry
            .register_tool::<i64, i64, _>(id, "1", true, |_, value| Ok(value + 1))
            .unwrap();
    }
    registry
        .register_workflow(Workflow::new(
            "parallel-reopen",
            "1",
            WorkflowNode::Parallel {
                id: "root".into(),
                branches: vec![tool("left", "left"), tool("right", "right")],
                max_concurrency: 2,
            },
        ))
        .unwrap();
    registry
}

#[tokio::test]
async fn parallel_approvals_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("parallel-reopen.sqlite");
    let runtime = Runtime::open(&db, parallel_approval_registry())
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "parallel-reopen",
            thread.id,
            Target {
                kind: TargetKind::Workflow,
                id: "parallel-reopen".into(),
                version: None,
            },
            json!(1),
        ))
        .await
        .unwrap();
    let waiting = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = runtime.get_run(&run.id).await.unwrap();
            if current.pending_approvals.len() == 2 {
                break current;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let ids: Vec<_> = waiting
        .pending_approvals
        .into_iter()
        .map(|approval| approval.call_id)
        .collect();
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&db).await;
    let runtime = Runtime::open(&db, parallel_approval_registry())
        .await
        .unwrap();
    let pending = runtime.get_run(&run.id).await.unwrap().pending_approvals;
    assert_eq!(pending.len(), 2);
    for id in ids {
        runtime.approve_tool_call(&run.id, &id).await.unwrap();
        runtime.approve_tool_call(&run.id, &id).await.unwrap();
    }
    let completed = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(completed.output, Some(json!({"left":2,"right":2})));
}

#[tokio::test]
async fn approved_branch_runs_while_sibling_is_in_flight() {
    let dir = tempfile::tempdir().unwrap();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let approved_done = Arc::new(tokio::sync::Notify::new());
    let mut registry = Registry::new();
    let entered_tool = entered.clone();
    let release_tool = release.clone();
    registry
        .register_async_tool::<i64, i64, _, _>("slow", "1", false, move |_, value| {
            let entered = entered_tool.clone();
            let release = release_tool.clone();
            async move {
                entered.notify_one();
                release.notified().await;
                Ok(value)
            }
        })
        .unwrap();
    let approved = approved_done.clone();
    registry
        .register_tool::<i64, i64, _>("approved", "1", true, move |_, value| {
            approved.notify_one();
            Ok(value)
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "approval-running",
            "1",
            WorkflowNode::Parallel {
                id: "root".into(),
                branches: vec![tool("a", "slow"), tool("b", "approved")],
                max_concurrency: 2,
            },
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("approval-running.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "approval-running",
            thread.id,
            Target {
                kind: TargetKind::Workflow,
                id: "approval-running".into(),
                version: None,
            },
            json!(1),
        ))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    let pending = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = runtime.get_run(&run.id).await.unwrap();
            if let Some(approval) = current.pending_approvals.first() {
                break approval.call_id.clone();
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    runtime.approve_tool_call(&run.id, &pending).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), approved_done.notified())
        .await
        .unwrap();
    release.notify_one();
    let completed = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(completed.output, Some(json!({"a":1,"b":1})));
}

#[tokio::test]
async fn parallel_failure_invalidates_pending_approval_but_preserves_history() {
    let dir = tempfile::tempdir().unwrap();
    let release = Arc::new(tokio::sync::Notify::new());
    let mut registry = Registry::new();
    let trigger = release.clone();
    registry
        .register_async_tool::<i64, i64, _, _>("fail", "1", false, move |_, _| {
            let trigger = trigger.clone();
            async move {
                trigger.notified().await;
                Err(ruza::Error::KnownToolFailure {
                    code: ruza::ErrorCode::custom("stop"),
                    message: "stop".into(),
                    retryable: false,
                })
            }
        })
        .unwrap();
    registry
        .register_tool::<i64, i64, _>("approve", "1", true, |_, n| Ok(n))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "failure-approval",
            "1",
            WorkflowNode::Parallel {
                id: "root".into(),
                max_concurrency: 2,
                branches: vec![tool("a", "fail"), tool("b", "approve")],
            },
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("failure-approval.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "failure-approval",
            thread.id,
            Target {
                kind: TargetKind::Workflow,
                id: "failure-approval".into(),
                version: None,
            },
            json!(1),
        ))
        .await
        .unwrap();
    let approval_id = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = runtime.get_run(&run.id).await.unwrap();
            if let Some(approval) = current.pending_approvals.first() {
                break approval.call_id.clone();
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    release.notify_one();
    let failed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = runtime.get_run(&run.id).await.unwrap();
            if current.status == RunStatus::Failed {
                break current;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(failed.pending_approvals.is_empty());
    assert!(
        runtime
            .list_approvals(&run.id, Some(ruza::ApprovalStatus::Pending))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        runtime.list_approvals(&run.id, None).await.unwrap().len(),
        1
    );
    assert!(matches!(
        runtime.approve_tool_call(&run.id, &approval_id).await,
        Err(ruza::Error::Conflict(_))
    ));
}

#[tokio::test]
async fn approval_during_unknown_waits_for_resolution_before_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let trigger = Arc::new(tokio::sync::Notify::new());
    let count = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    let fire = trigger.clone();
    registry
        .register_async_tool::<i64, i64, _, _>("unknown", "1", false, move |_, _| {
            let fire = fire.clone();
            async move {
                fire.notified().await;
                Err(ruza::Error::Internal("effect unknown".into()))
            }
        })
        .unwrap();
    let calls = count.clone();
    registry
        .register_tool::<i64, i64, _>("approved", "1", true, move |_, n| {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(n)
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "unknown-approval",
            "1",
            WorkflowNode::Parallel {
                id: "root".into(),
                max_concurrency: 2,
                branches: vec![tool("a", "unknown"), tool("b", "approved")],
            },
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("unknown-approval.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "unknown-approval",
            thread.id,
            Target {
                kind: TargetKind::Workflow,
                id: "unknown-approval".into(),
                version: None,
            },
            json!(1),
        ))
        .await
        .unwrap();
    let approval_id = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = runtime.get_run(&run.id).await.unwrap();
            if let Some(approval) = current.pending_approvals.first() {
                break approval.call_id.clone();
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    trigger.notify_one();
    let call_id = ruza::CallId::from(
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let current = runtime.get_run(&run.id).await.unwrap();
                let events = runtime.events(&run.id, 0, 100).await.unwrap();
                if current.status == RunStatus::OutcomeUnknown
                    && let Some(event) = events
                        .events
                        .iter()
                        .find(|event| event.event_type == "ruza-tool-outcome-unknown")
                {
                    break event.payload["tool_call_id"].as_str().unwrap().to_string();
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap(),
    );
    runtime
        .approve_tool_call(&run.id, &approval_id)
        .await
        .unwrap();
    assert_eq!(
        runtime.get_run(&run.id).await.unwrap().status,
        RunStatus::OutcomeUnknown
    );
    assert_eq!(count.load(Ordering::SeqCst), 0);
    runtime
        .resolve(
            &run.id,
            &call_id,
            ruza::Resolution::Completed { output: json!(1) },
        )
        .await
        .unwrap();
    let completed = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(completed.output, Some(json!({"a":1,"b":1})));
    assert_eq!(count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn retry_budget_exhaustion_fails_without_extra_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let mut registry = Registry::new();
    registry
        .register_tool::<i64, i64, _>("always-fail", "1", false, move |_, _| {
            seen.fetch_add(1, Ordering::SeqCst);
            Err(ruza::Error::KnownToolFailure {
                code: ruza::ErrorCode::custom("temporary"),
                message: "retry later".into(),
                retryable: true,
            })
        })
        .unwrap();
    let mut root = tool("step", "always-fail");
    if let WorkflowNode::Tool { retry, .. } = &mut root {
        retry.max_attempts = 2;
    }
    registry
        .register_workflow(Workflow::new("exhaust", "1", root))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("exhaust.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "exhaust",
            thread.id,
            Target {
                kind: TargetKind::Workflow,
                id: "exhaust".into(),
                version: None,
            },
            json!(1),
        ))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = runtime.get_run(&run.id).await.unwrap();
            if current.status == RunStatus::Failed {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn parallel_panicked_tool_is_unknown_and_sibling_is_drained() {
    let dir = tempfile::tempdir().unwrap();
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let finished = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    let first = barrier.clone();
    registry
        .register_async_tool::<i64, i64, _, _>("panic", "1", false, move |_, _| {
            let barrier = first.clone();
            async move {
                barrier.wait().await;
                panic!("test tool panic");
                #[allow(unreachable_code)]
                Ok(0)
            }
        })
        .unwrap();
    let second = barrier.clone();
    let done = finished.clone();
    registry
        .register_async_tool::<i64, i64, _, _>("sibling", "1", false, move |context, n| {
            let barrier = second.clone();
            let done = done.clone();
            async move {
                barrier.wait().await;
                context.cancelled().await;
                done.fetch_add(1, Ordering::SeqCst);
                Ok(n)
            }
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "panic-parallel",
            "1",
            WorkflowNode::Parallel {
                id: "root".into(),
                max_concurrency: 2,
                branches: vec![tool("a", "panic"), tool("b", "sibling")],
            },
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("panic-parallel.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "panic-parallel",
            thread.id,
            Target {
                kind: TargetKind::Workflow,
                id: "panic-parallel".into(),
                version: None,
            },
            json!(1),
        ))
        .await
        .unwrap();
    let call_id = ruza::CallId::from(
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let current = runtime.get_run(&run.id).await.unwrap();
                let events = runtime.events(&run.id, 0, 100).await.unwrap();
                if current.status == RunStatus::OutcomeUnknown
                    && finished.load(Ordering::SeqCst) == 1
                    && let Some(event) = events
                        .events
                        .iter()
                        .find(|event| event.event_type == "ruza-tool-outcome-unknown")
                {
                    break event.payload["tool_call_id"].as_str().unwrap().to_string();
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap(),
    );
    runtime
        .resolve(
            &run.id,
            &call_id,
            ruza::Resolution::Completed { output: json!(1) },
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if runtime.get_run(&run.id).await.unwrap().status == RunStatus::Failed {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(finished.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn map_and_foreach_preserve_order_and_limit_concurrency() {
    let dir = tempfile::tempdir().unwrap();
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let starts = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    let running = active.clone();
    let maximum = peak.clone();
    let started = starts.clone();
    registry
        .register_async_tool::<i64, i64, _, _>("double", "1", false, move |_, value| {
            let running = running.clone();
            let maximum = maximum.clone();
            let started = started.clone();
            async move {
                let current = running.fetch_add(1, Ordering::SeqCst) + 1;
                maximum.fetch_max(current, Ordering::SeqCst);
                started.fetch_add(1, Ordering::SeqCst);
                if value == 1 {
                    // Hold the first slot until another item has started beside it, so the peak
                    // reflects the executor's concurrency rather than how fast the host runs.
                    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
                    while started.load(Ordering::SeqCst) < 2
                        && tokio::time::Instant::now() < deadline
                    {
                        tokio::time::sleep(Duration::from_millis(2)).await;
                    }
                } else {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                running.fetch_sub(1, Ordering::SeqCst);
                Ok(value * 2)
            }
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "foreach",
            "1",
            WorkflowNode::sequence(
                "root",
                vec![
                    WorkflowNode::map("extract", "/items"),
                    WorkflowNode::for_each("each", tool("double", "double"), 2),
                ],
            ),
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("foreach.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "foreach",
            thread.id,
            Target::new(TargetKind::Workflow, "foreach"),
            json!({"items":[1,2,3]}),
        ))
        .await
        .unwrap();
    let completed = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(completed.output, Some(json!([2, 4, 6])));
    assert_eq!(peak.load(Ordering::SeqCst), 2);
    let nodes = runtime.nodes(&run.id).await.unwrap();
    let mut iterations: Vec<_> = nodes
        .iter()
        .filter(|node| node.key.node_path.last().is_some_and(|id| id == "double"))
        .map(|node| node.key.iteration_path.clone())
        .collect();
    iterations.sort();
    assert_eq!(iterations, vec![vec![0], vec![1], vec![2]]);
}

fn foreach_approval_registry(calls: Arc<AtomicUsize>) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<i64, i64, _>("approved-double", "1", true, move |_, value| {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(value * 2)
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "foreach-approval",
            "1",
            WorkflowNode::for_each("each", tool("double", "approved-double"), 2),
        ))
        .unwrap();
    registry
}

#[tokio::test]
async fn foreach_reopen_reuses_completed_item_and_pending_approvals() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("foreach-reopen.sqlite");
    let calls = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(&db, foreach_approval_registry(calls.clone()))
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "foreach-reopen",
            thread.id,
            Target::new(TargetKind::Workflow, "foreach-approval"),
            json!([1, 2, 3]),
        ))
        .await
        .unwrap();
    let pending = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let approvals = runtime
                .list_approvals(&run.id, Some(ruza::ApprovalStatus::Pending))
                .await
                .unwrap();
            if approvals.len() == 3 {
                break approvals;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    runtime
        .approve_tool_call(&run.id, &pending[0].call_id)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let nodes = runtime.nodes(&run.id).await.unwrap();
            if nodes.iter().any(|node| {
                node.key.iteration_path == vec![0] && node.status == ruza::NodeStatus::Success
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&db).await;
    let runtime = Runtime::open(&db, foreach_approval_registry(calls.clone()))
        .await
        .unwrap();
    runtime
        .approve_tool_call(&run.id, &pending[0].call_id)
        .await
        .unwrap();
    for approval in &pending[1..] {
        runtime
            .approve_tool_call(&approval.run_id, &approval.call_id)
            .await
            .unwrap();
    }
    let completed = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(completed.output, Some(json!([2, 4, 6])));
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn foreach_empty_array_completes_without_calling_tool() {
    let dir = tempfile::tempdir().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(
        dir.path().join("empty-foreach.sqlite"),
        foreach_approval_registry(calls.clone()),
    )
    .await
    .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "empty-foreach",
            thread.id,
            Target::new(TargetKind::Workflow, "foreach-approval"),
            json!([]),
        ))
        .await
        .unwrap();
    let completed = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(completed.output, Some(json!([])));
    assert!(completed.pending_approvals.is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn map_missing_pointer_fails_without_downstream_effect() {
    let dir = tempfile::tempdir().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let mut registry = Registry::new();
    registry
        .register_tool::<i64, i64, _>("effect", "1", false, move |_, value| {
            seen.fetch_add(1, Ordering::SeqCst);
            Ok(value)
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "missing",
            "1",
            WorkflowNode::sequence(
                "root",
                vec![
                    WorkflowNode::map("extract", "/missing"),
                    WorkflowNode::tool("effect", "effect"),
                ],
            ),
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("missing.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "missing",
            thread.id,
            Target::new(TargetKind::Workflow, "missing"),
            json!({}),
        ))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if runtime.get_run(&run.id).await.unwrap().status == RunStatus::Failed {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn foreach_nested_parallel_obeys_both_limits() {
    let dir = tempfile::tempdir().unwrap();
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let mut registry = Registry::new();
    for id in ["a", "b"] {
        let active = active.clone();
        let peak = peak.clone();
        let barrier = barrier.clone();
        registry
            .register_async_tool::<i64, i64, _, _>(id, "1", false, move |_, value| {
                let active = active.clone();
                let peak = peak.clone();
                let barrier = barrier.clone();
                async move {
                    let current = active.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(current, Ordering::SeqCst);
                    // Require real overlap instead of assuming dispatch completes within a wall-clock window.
                    barrier.wait().await;
                    active.fetch_sub(1, Ordering::SeqCst);
                    Ok(value)
                }
            })
            .unwrap();
    }
    let body = WorkflowNode::Parallel {
        id: "inner".into(),
        max_concurrency: 2,
        branches: vec![tool("a", "a"), tool("b", "b")],
    };
    registry
        .register_workflow(Workflow::new(
            "nested-foreach",
            "1",
            WorkflowNode::for_each("each", body, 2),
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("nested-foreach.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "nested-foreach",
            thread.id,
            Target::new(TargetKind::Workflow, "nested-foreach"),
            json!([1, 2]),
        ))
        .await
        .unwrap();
    let completed = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(completed.output, Some(json!([{"a":1,"b":1},{"a":2,"b":2}])));
    assert_eq!(peak.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn map_pointer_supports_null_and_escaped_keys() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_workflow(Workflow::new(
            "map-null",
            "1",
            WorkflowNode::map("extract", "/a~1b/~0"),
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("map-null.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "map-null",
            thread.id,
            Target::new(TargetKind::Workflow, "map-null"),
            json!({"a/b":{"~":null}}),
        ))
        .await
        .unwrap();
    let completed = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(completed.completed_output(), Some(serde_json::Value::Null));
}

#[tokio::test]
async fn foreach_unknown_pauses_remaining_items_until_reconciled() {
    let dir = tempfile::tempdir().unwrap();
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let release = Arc::new(tokio::sync::Notify::new());
    let later = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    let pair = barrier.clone();
    let signal = release.clone();
    let later_calls = later.clone();
    registry
        .register_async_tool::<i64, i64, _, _>("item", "1", false, move |_, value| {
            let pair = pair.clone();
            let signal = signal.clone();
            let later_calls = later_calls.clone();
            async move {
                match value {
                    1 => {
                        pair.wait().await;
                        signal.notified().await;
                        Ok(10)
                    }
                    2 => {
                        pair.wait().await;
                        Err(ruza::Error::Internal("effect unknown".into()))
                    }
                    _ => {
                        later_calls.fetch_add(1, Ordering::SeqCst);
                        Ok(30)
                    }
                }
            }
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "foreach-unknown",
            "1",
            WorkflowNode::for_each("each", tool("item", "item"), 2),
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("foreach-unknown.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "foreach-unknown",
            thread.id,
            Target::new(TargetKind::Workflow, "foreach-unknown"),
            json!([1, 2, 3]),
        ))
        .await
        .unwrap();
    let call_id = ruza::CallId::from(
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let current = runtime.get_run(&run.id).await.unwrap();
                let events = runtime.events(&run.id, 0, 100).await.unwrap();
                if current.status == RunStatus::OutcomeUnknown
                    && let Some(event) = events
                        .events
                        .iter()
                        .find(|event| event.event_type == "ruza-tool-outcome-unknown")
                {
                    break event.payload["tool_call_id"].as_str().unwrap().to_string();
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap(),
    );
    assert_eq!(later.load(Ordering::SeqCst), 0);
    runtime
        .resolve(
            &run.id,
            &call_id,
            ruza::Resolution::Completed { output: json!(20) },
        )
        .await
        .unwrap();
    release.notify_one();
    let completed = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(completed.output, Some(json!([10, 20, 30])));
    assert_eq!(later.load(Ordering::SeqCst), 1);
}
