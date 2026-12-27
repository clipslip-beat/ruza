#![cfg(feature = "code-mode")]
//! Reconciliation of nested writes uses durable child identities and projected results.

#[path = "support/code_mode_fixture.rs"]
mod fixture;

use ruza::code_mode::CodeModeCallStatus;
use ruza::processors::{ProcessorRef, ProcessorStage};
use ruza::{
    AgentDefinition, Registry, Resolution, Run, RunStatus, Runtime, StartRun, Target, TargetKind,
};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct Receipt {
    value: i64,
    private: String,
}

struct Harness {
    runtime: Runtime,
    run: Run,
    child: String,
    outer: String,
    effects: Arc<AtomicUsize>,
    projections: Arc<AtomicUsize>,
    fixture: fixture::Fixture,
    _dir: tempfile::TempDir,
}

async fn until(runtime: &Runtime, id: &str, ready: impl Fn(&Run) -> bool) -> Run {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if ready(&run) {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("reconciliation did not reach expected boundary")
}

async fn attempts(h: &Harness) -> u64 {
    h.runtime
        .get_budget_usage(&h.run.id)
        .await
        .unwrap()
        .unwrap()
        .tool_attempts
}

async fn harness() -> Harness {
    let fixture = fixture::Fixture::start(
        "const receipt=JSON.parse(await tools.call('write',{})); return {verified:receipt.value};",
    )
    .await;
    let effects = Arc::new(AtomicUsize::new(0));
    let projections = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    registry.register_code_mode("execute_js", "1").unwrap();
    let observed = effects.clone();
    registry
        .register_tool::<Value, Receipt, _>("write", "1", true, move |_, _| {
            observed.fetch_add(1, Ordering::SeqCst);
            Err(ruza::Error::Internal(
                "effect applied but result unavailable".into(),
            ))
        })
        .unwrap();
    let observed = projections.clone();
    registry
        .register_processor_stages(
            "receipt",
            "1",
            [ProcessorStage::ToolResult],
            json!({}),
            move |_, mut value, _| {
                if value.get("private").is_some() {
                    observed.fetch_add(1, Ordering::SeqCst);
                    value.as_object_mut().unwrap().remove("private");
                    value["value"] = json!(value["value"].as_i64().unwrap() + 1);
                }
                Ok(value)
            },
        )
        .unwrap();
    registry
        .set_tool_model_output_formatter("write", "1", |value| {
            assert!(value.get("private").is_none());
            json!({"value":value["value"].as_i64().unwrap()*2}).to_string()
        })
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new("programmer", "1", fixture::model(&fixture.base))
                .with_tools(["execute_js", "write"])
                .with_tool_result_processors(vec![ProcessorRef::new("receipt", "1", json!({}))]),
        )
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start_with_budget(
            StartRun::new(
                "reconcile",
                thread.id,
                Target::new(TargetKind::Agent, "programmer"),
                json!("write once"),
            ),
            ruza::options::BudgetSpec {
                max_tool_attempts: Some(2),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let pending = until(&runtime, &run.id, |r| r.status == RunStatus::Suspended).await;
    let child = pending.pending_approvals[0].call_id.clone();
    runtime.approve_tool_call(&run.id, &child).await.unwrap();
    until(&runtime, &run.id, |r| r.status == RunStatus::OutcomeUnknown).await;
    // Invalid output cannot mutate state; use it to observe driver retirement.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let error = runtime.resolve(&run.id, &child, Resolution::Completed {
                output: json!({"value":"invalid", "private":"x"}),
            }).await.unwrap_err();
            if matches!(error, ruza::Error::Conflict(ref message) if message.contains("still settling")) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            } else {
                break;
            }
        }
    }).await.expect("unknown driver did not retire");
    let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].id, child);
    assert_eq!(calls[0].status, CodeModeCallStatus::OutcomeUnknown);
    let outer = calls[0].outer_call_id.clone();
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    Harness {
        runtime,
        run,
        child,
        outer,
        effects,
        projections,
        fixture,
        _dir: dir,
    }
}

fn completed(value: i64) -> Resolution {
    Resolution::Completed {
        output: json!({"value":value,"private":"must-not-reach-script"}),
    }
}

async fn assert_completed(h: &Harness) {
    let done = until(&h.runtime, &h.run.id, |r| r.status == RunStatus::Success).await;
    assert_eq!(done.status, RunStatus::Success);
    let calls = h
        .runtime
        .list_code_mode_calls(&h.run.id, None)
        .await
        .unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].status, CodeModeCallStatus::Completed);
    assert_eq!(calls[0].output, Some(json!("{\"value\":42}")));
    assert!(calls[0].reconciled_at.is_some());
    let events = h.runtime.events(&h.run.id, 0, 1000).await.unwrap();
    let receipts = events
        .events
        .iter()
        .filter(|event| {
            event.payload["reconciled"] == true && event.payload["tool_call_id"] == h.child
        })
        .collect::<Vec<_>>();
    assert_eq!(receipts.len(), 1, "{events:?}");
    assert_eq!(receipts[0].event_type, "ruza-script-call-reconciled");
    assert_eq!(receipts[0].from, "USER");
    assert_eq!(receipts[0].payload["resolution"], "completed");
    assert_eq!(receipts[0].payload["outer_call_id"], h.outer);
    for field in ["output", "result", "raw", "error", "private"] {
        assert!(receipts[0].payload.get(field).is_none(), "{field}");
    }
    assert_eq!(
        receipts[0].payload,
        json!({
            "reconciled":true,"tool_call_id":h.child,
            "outer_call_id":h.outer,"resolution":"completed"
        })
    );
    assert!(
        events
            .events
            .iter()
            .all(|event| event.event_type != "tool-result"
                || event.payload["tool_call_id"] != h.child)
    );
    assert_eq!(h.effects.load(Ordering::SeqCst), 1);
    assert_eq!(h.projections.load(Ordering::SeqCst), 1);
    assert_eq!(attempts(h).await, 2);
    let requests = h.fixture.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    let feedback = requests[1].to_string();
    assert!(
        feedback.contains("verified") && feedback.contains("42"),
        "{feedback}"
    );
    assert!(!feedback.contains("must-not-reach-script"));
}

#[tokio::test]
async fn child_resolution_validates_raw_schema_and_projects_once_before_replay() {
    let h = harness().await;
    let events = h.runtime.events(&h.run.id, 0, 1000).await.unwrap();
    assert!(matches!(
        h.runtime
            .resolve(
                &h.run.id,
                &h.child,
                Resolution::Completed {
                    output: json!({"value":"wrong","private":"x"})
                }
            )
            .await,
        Err(ruza::Error::Invalid(_))
    ));
    assert_eq!(
        h.runtime.get_run(&h.run.id).await.unwrap().status,
        RunStatus::OutcomeUnknown
    );
    assert_eq!(
        serde_json::to_value(h.runtime.events(&h.run.id, 0, 1000).await.unwrap()).unwrap(),
        serde_json::to_value(events).unwrap()
    );
    assert_eq!(h.projections.load(Ordering::SeqCst), 0);
    assert!(
        h.runtime
            .list_code_mode_calls(&h.run.id, None)
            .await
            .unwrap()[0]
            .reconciled_at
            .is_none()
    );
    assert_eq!(
        h.runtime
            .list_code_mode_calls(&h.run.id, None)
            .await
            .unwrap()[0]
            .status,
        CodeModeCallStatus::OutcomeUnknown
    );
    h.runtime
        .resolve(&h.run.id, &h.child, completed(20))
        .await
        .unwrap();
    assert_completed(&h).await;
    let before = serde_json::to_value(h.runtime.events(&h.run.id, 0, 1000).await.unwrap()).unwrap();
    h.runtime
        .resolve(&h.run.id, &h.child, completed(20))
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(h.runtime.events(&h.run.id, 0, 1000).await.unwrap()).unwrap(),
        before
    );
    assert_completed(&h).await;
    h.runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn concurrent_equal_resolutions_share_one_receipt_and_conflicts_do_not_replace_it() {
    let h = harness().await;
    let (a, b, c, d) = tokio::join!(
        h.runtime.resolve(&h.run.id, &h.child, completed(20)),
        h.runtime.resolve(&h.run.id, &h.child, completed(20)),
        h.runtime.resolve(&h.run.id, &h.child, completed(20)),
        h.runtime.resolve(&h.run.id, &h.child, completed(20)),
    );
    for result in [a, b, c, d] {
        result.unwrap();
    }
    assert_completed(&h).await;
    assert!(
        h.runtime
            .resolve(&h.run.id, &h.child, completed(21))
            .await
            .is_err()
    );
    assert_completed(&h).await;
    h.runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn competing_resolutions_have_one_winner_and_other_run_or_wrapper_cannot_impersonate_child() {
    let h = harness().await;
    let thread = h.runtime.create_thread(None, None).await.unwrap();
    let other = h
        .runtime
        .start(StartRun::new(
            "other",
            thread.id,
            Target::new(TargetKind::Agent, "programmer"),
            json!("independent"),
        ))
        .await
        .unwrap();
    assert!(
        h.runtime
            .resolve(&other.id, &h.child, completed(20))
            .await
            .is_err()
    );
    assert!(
        h.runtime
            .resolve(&h.run.id, &h.outer, completed(20))
            .await
            .is_err()
    );
    assert_eq!(
        h.runtime
            .list_code_mode_calls(&h.run.id, None)
            .await
            .unwrap()[0]
            .status,
        CodeModeCallStatus::OutcomeUnknown
    );
    let (a, b) = tokio::join!(
        h.runtime.resolve(&h.run.id, &h.child, completed(20)),
        h.runtime.resolve(&h.run.id, &h.child, completed(21))
    );
    assert_ne!(a.is_ok(), b.is_ok());
    until(&h.runtime, &h.run.id, |r| r.status == RunStatus::Success).await;
    let calls = h
        .runtime
        .list_code_mode_calls(&h.run.id, None)
        .await
        .unwrap();
    assert_eq!(
        calls[0].output,
        Some(json!(if a.is_ok() {
            "{\"value\":42}"
        } else {
            "{\"value\":44}"
        }))
    );
    assert_eq!(h.effects.load(Ordering::SeqCst), 1);
    assert_eq!(h.projections.load(Ordering::SeqCst), 1);
    assert_eq!(attempts(&h).await, 2);
    h.runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn cancelled_unknown_write_can_be_reconciled_without_resurrecting_script_or_model() {
    let h = harness().await;
    h.runtime.cancel(&h.run.id).await.unwrap();
    let before = h.fixture.requests.lock().unwrap().len();
    let resolved = h
        .runtime
        .resolve(&h.run.id, &h.child, completed(20))
        .await
        .unwrap();
    assert_eq!(resolved.status, RunStatus::Canceled);
    assert!(resolved.pending_approvals.is_empty());
    h.runtime
        .resolve(&h.run.id, &h.child, completed(20))
        .await
        .unwrap();
    h.runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    assert_eq!(h.fixture.requests.lock().unwrap().len(), before);
    assert_eq!(h.effects.load(Ordering::SeqCst), 1);
    assert_eq!(attempts(&h).await, 2);
    assert_eq!(
        h.runtime
            .list_code_mode_calls(&h.run.id, None)
            .await
            .unwrap()[0]
            .status,
        CodeModeCallStatus::Completed
    );
}

#[tokio::test]
async fn failed_resolution_returns_known_failure_without_retrying_write() {
    let h = harness().await;
    let resolution = Resolution::Failed {
        error: ruza::ErrorBody {
            code: ruza::ErrorCode::custom("externally_confirmed_failure"),
            message: "operator verified failed effect".into(),
        },
    };
    h.runtime
        .resolve(&h.run.id, &h.child, resolution.clone())
        .await
        .unwrap();
    until(&h.runtime, &h.run.id, |r| r.status == RunStatus::Success).await;
    h.runtime
        .resolve(&h.run.id, &h.child, resolution)
        .await
        .unwrap();
    assert!(
        h.runtime
            .resolve(&h.run.id, &h.child, completed(20))
            .await
            .is_err()
    );
    let calls = h
        .runtime
        .list_code_mode_calls(&h.run.id, None)
        .await
        .unwrap();
    assert_eq!(calls[0].status, CodeModeCallStatus::Failed);
    assert!(calls[0].output.is_none());
    assert!(calls[0].reconciled_at.is_some());
    let events = h.runtime.events(&h.run.id, 0, 1000).await.unwrap();
    let receipts = events
        .events
        .iter()
        .filter(|event| event.event_type == "ruza-script-call-reconciled")
        .collect::<Vec<_>>();
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].from, "USER");
    assert_eq!(
        receipts[0].payload,
        json!({
            "reconciled":true,"tool_call_id":h.child,
            "outer_call_id":h.outer,"resolution":"failed"
        })
    );
    assert_eq!(h.effects.load(Ordering::SeqCst), 1);
    assert_eq!(h.projections.load(Ordering::SeqCst), 0);
    assert_eq!(attempts(&h).await, 2);
    assert_eq!(h.fixture.requests.lock().unwrap().len(), 2);
    h.runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn legacy_read_only_unknown_script_keeps_outer_reconciliation() {
    let fixture = fixture::Fixture::start("return await tools.call('read',{});").await;
    let executions = Arc::new(AtomicUsize::new(0));
    let observed = executions.clone();
    let mut registry = Registry::new();
    registry.register_code_mode("execute_js", "1").unwrap();
    registry
        .register_tool::<Value, Value, _>("read", "1", false, move |_, _| {
            observed.fetch_add(1, Ordering::SeqCst);
            Err(ruza::Error::Internal("read result unavailable".into()))
        })
        .unwrap();
    registry.set_tool_read_only("read", "1", true).unwrap();
    registry
        .register_agent(
            AgentDefinition::new("reader", "1", fixture::model(&fixture.base))
                .with_tools(["execute_js", "read"]),
        )
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "legacy",
            thread.id,
            Target::new(TargetKind::Agent, "reader"),
            json!("read"),
        ))
        .await
        .unwrap();
    until(&runtime, &run.id, |r| r.status == RunStatus::OutcomeUnknown).await;
    let calls = runtime.list_code_mode_calls(&run.id, None).await.unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].status, CodeModeCallStatus::OutcomeUnknown);
    runtime
        .resolve(
            &run.id,
            &calls[0].outer_call_id,
            Resolution::Completed {
                output: json!({"recovered":true}),
            },
        )
        .await
        .unwrap();
    until(&runtime, &run.id, |r| r.status == RunStatus::Success).await;
    assert_eq!(executions.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.requests.lock().unwrap().len(), 2);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn a_cancelled_script_can_be_settled_without_its_definition() {
    let h = harness().await;
    let database = h._dir.path().join("db");
    h.runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(h.runtime);

    let failed = || Resolution::Failed {
        error: ruza::ErrorBody {
            code: ruza::ErrorCode::ToolFailure,
            message: "no effect".into(),
        },
    };
    let runtime = Runtime::open_admin(&database).await.unwrap();
    let refused = runtime.resolve(&h.run.id, &h.child, failed()).await;
    assert!(
        matches!(refused, Err(ruza::Error::Conflict(_))),
        "{refused:?}"
    );
    runtime.cancel(&h.run.id).await.unwrap();
    runtime
        .resolve(&h.run.id, &h.child, failed())
        .await
        .unwrap();
    let ended = until(&runtime, &h.run.id, |run| {
        run.status != RunStatus::OutcomeUnknown
    })
    .await;
    assert_eq!(ended.status, RunStatus::Canceled);
    assert_eq!(h.effects.load(Ordering::SeqCst), 1);
}
