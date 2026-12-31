//! Error codes keep their original wire form when persisted through old snapshots, manual reconciliation and tool retries.
#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::{
    Error, ErrorBody, ErrorCode, EventKind, Registry, Resolution, RunStatus, Runtime, StartRun,
    Target, TargetKind, Workflow, WorkflowNode,
};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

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
                    RunStatus::Failed | RunStatus::Canceled | RunStatus::Tripwire
                ),
                "unexpected terminal status: {run:?}"
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("timed out waiting for error code test status")
}
fn echo_registry() -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("echo", "1", false, |_, input| Ok(input))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "echo",
            "1",
            WorkflowNode::tool("step", "echo"),
        ))
        .unwrap();
    registry
}
#[tokio::test]
async fn historical_run_errors_preserve_case_whitespace_unicode_and_empty_codes_on_reopen() {
    let codes = [
        "HOST/MixedCase",
        "  with spaces\t",
        "宿主/错误码",
        "",
        "provider_timeout",
    ];
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("db.sqlite");
    let runtime = Runtime::open(&db, echo_registry()).await.unwrap();
    let mut runs = Vec::new();
    for (index, code) in codes.iter().enumerate() {
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                format!("historical-{index}"),
                thread.id,
                Target::new(TargetKind::Workflow, "echo"),
                json!({"code":code}),
            ))
            .await
            .unwrap();
        let done = until(&runtime, &run.id, RunStatus::Success).await;
        runs.push(done);
    }
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    drop(runtime);
    let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", db.display()))
        .await
        .unwrap();
    for (run, code) in runs.iter().zip(codes) {
        let mut old = serde_json::to_value(run).unwrap();
        old["status"] = json!("failed");
        old["error"] = json!({"code":code,"message":"legacy error"});
        // Old runs have neither the three result fields nor typed error code labels.
        for key in ["finish_reason", "suspended", "suspend_payload"] {
            old.as_object_mut().unwrap().remove(key);
        }
        sqlx::query("UPDATE runs SET data=? WHERE id=?")
            .bind(serde_json::to_string(&old).unwrap())
            .bind(&run.id)
            .execute(&pool)
            .await
            .unwrap();
    }
    pool.close().await;
    for _ in 0..2 {
        let runtime = Runtime::open(&db, echo_registry()).await.unwrap();
        for (run, code) in runs.iter().zip(codes) {
            let restored = runtime.get_run(&run.id).await.unwrap();
            let error = restored.error.as_ref().unwrap();
            assert_eq!(restored.status, RunStatus::Failed);
            assert_eq!(error.code.as_str(), code);
            assert_eq!(
                serde_json::to_value(error).unwrap(),
                json!({"code":code,"message":"legacy error"})
            );
            if code == "provider_timeout" {
                assert_eq!(error.code, ErrorCode::ProviderTimeout);
                assert_eq!(ErrorCode::parse(code), Some(ErrorCode::ProviderTimeout));
            } else {
                assert!(ErrorCode::parse(code).is_none());
                assert!(matches!(error.code, ErrorCode::Custom(_)));
            }
            assert_eq!(ErrorCode::parse_wire(code), error.code);
        }
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
        drop(runtime);
    }
}

#[tokio::test]
async fn manual_failed_resolution_propagates_custom_code_to_run_node_attempt_and_events() {
    for code in ["Manual/Mixed", " \t人工判定\n", "", "provider_quota"] {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("db.sqlite");
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let mut registry = Registry::new();
        registry
            .register_tool::<Value, Value, _>("unknown", "1", false, move |_, _| {
                seen.fetch_add(1, Ordering::SeqCst);
                Err(Error::Internal("side effect pending verification".into()))
            })
            .unwrap();
        registry
            .register_workflow(Workflow::new(
                "unknown",
                "1",
                WorkflowNode::tool("step", "unknown"),
            ))
            .unwrap();
        let runtime = Runtime::open(&db, registry.clone()).await.unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                "unknown",
                thread.id,
                Target::new(TargetKind::Workflow, "unknown"),
                json!({}),
            ))
            .await
            .unwrap();
        until(&runtime, &run.id, RunStatus::OutcomeUnknown).await;
        let events = runtime.events(&run.id, 0, 200).await.unwrap();
        let call = &ruza::CallId::from(
            events
                .events
                .iter()
                .find(|e| e.kind() == Some(EventKind::RuzaToolOutcomeUnknown))
                .unwrap()
                .payload["tool_call_id"]
                .as_str()
                .unwrap(),
        );
        let error = ErrorBody {
            code: ErrorCode::custom(code),
            message: "manual confirmation failed".into(),
        };
        runtime
            .resolve(
                &run.id,
                call,
                Resolution::Failed {
                    error: error.clone(),
                },
            )
            .await
            .unwrap();
        let failed = until(&runtime, &run.id, RunStatus::Failed).await;
        assert_eq!(failed.error, Some(error.clone()));
        let node = runtime
            .nodes(&run.id)
            .await
            .unwrap()
            .into_iter()
            .find(|n| n.key.node_path == vec!["step"])
            .unwrap();
        assert_eq!(node.error, Some(error.clone()));
        let events = runtime.events(&run.id, 0, 200).await.unwrap();
        let result = events
            .events
            .iter()
            .find(|e| e.kind() == Some(EventKind::ToolResult))
            .unwrap();
        assert_eq!(result.payload["error"]["code"], code);
        assert_eq!(result.payload["is_error"], true);
        let status = events
            .events
            .iter()
            .rev()
            .find(|e| e.kind() == Some(EventKind::RuzaRunStatus))
            .unwrap();
        assert_eq!(status.payload["error"]["code"], code);
        let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", db.display()))
            .await
            .unwrap();
        let attempt: String = sqlx::query_scalar("SELECT error FROM tool_attempts WHERE call_id=?")
            .bind(call)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(serde_json::from_str::<ErrorBody>(&attempt).unwrap(), error);
        pool.close().await;
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
        drop(runtime);
        workspace_support::wait_for_release(&db).await;
        let runtime = Runtime::open(&db, registry).await.unwrap();
        assert_eq!(runtime.get_run(&run.id).await.unwrap().error, Some(error));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    }
}

#[tokio::test]
async fn known_tool_failure_retry_preserves_host_and_builtin_codes_in_attempts_and_events() {
    for code in [" \tHost/重试 ", "provider_rate_limit"] {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("db.sqlite");
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let failure = ErrorCode::custom(code);
        if code == "provider_rate_limit" {
            assert_eq!(failure, ErrorCode::ProviderRateLimit);
            assert_eq!(ErrorCode::parse(code), Some(ErrorCode::ProviderRateLimit));
        }
        let mut registry = Registry::new();
        registry
            .register_tool::<Value, Value, _>("retry", "1", false, move |_, input| {
                if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                    Err(Error::KnownToolFailure {
                        code: failure.clone(),
                        message: "retryable failure".into(),
                        retryable: true,
                    })
                } else {
                    Ok(input)
                }
            })
            .unwrap();
        let mut root = WorkflowNode::tool("step", "retry");
        if let WorkflowNode::Tool { retry, .. } = &mut root {
            retry.max_attempts = 2;
            retry.backoff_ms = 1;
        }
        registry
            .register_workflow(Workflow::new("retry", "1", root))
            .unwrap();
        let runtime = Runtime::open(&db, registry).await.unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                "retry",
                thread.id,
                Target::new(TargetKind::Workflow, "retry"),
                json!({"value":"unchanged"}),
            ))
            .await
            .unwrap();
        let done = until(&runtime, &run.id, RunStatus::Success).await;
        assert_eq!(done.output, Some(json!({"value":"unchanged"})));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let events = runtime.events(&run.id, 0, 200).await.unwrap();
        let retries = events
            .events
            .iter()
            .filter(|e| e.kind() == Some(EventKind::ToolError))
            .collect::<Vec<_>>();
        assert_eq!(retries.len(), 1);
        assert_eq!(retries[0].event_type, "tool-error");
        assert_eq!(retries[0].payload["error"]["code"], code);
        assert_eq!(retries[0].payload["attempt"], 1);
        let call = retries[0].payload["tool_call_id"].as_str().unwrap();
        let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", db.display()))
            .await
            .unwrap();
        let rows: Vec<(String, Option<String>)> = sqlx::query_as(
            "SELECT status,error FROM tool_attempts WHERE call_id=? ORDER BY attempt_no",
        )
        .bind(call)
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].0, "failed");
        assert_eq!(rows[1].0, "completed");
        let error: ErrorBody = serde_json::from_str(rows[0].1.as_deref().unwrap()).unwrap();
        assert_eq!(error.code, ErrorCode::custom(code));
        assert_eq!(serde_json::to_value(error).unwrap()["code"], code);
        pool.close().await;
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    }
}
