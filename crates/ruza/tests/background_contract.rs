//! Public Runtime contracts for local background ownership, budgets, and frozen admission.
#[path = "background_contract/busy_thread.rs"]
mod busy_thread;
#[allow(dead_code)]
#[path = "support/guardrail_fixture.rs"]
mod fixture;

use ruza::{
    AgentDefinition, AgentModel, AgentSelection, BudgetSpec, DefinitionKind, DefinitionRef,
    ModelRef, Registry, Resolution, RunStatus, Runtime, ScriptedTurn, StartRun, Target, TargetKind,
    Workflow, WorkflowNode,
};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify;

fn flow(registry: &mut Registry, tool: &str) {
    registry
        .register_workflow(Workflow {
            id: "slow_flow".into(),
            version: "1".into(),
            state: None,
            root: WorkflowNode::Tool {
                id: "work".into(),
                tool_id: tool.into(),
                retry: Default::default(),
            },
        })
        .unwrap();
    registry
        .register_background_workflow(
            "launch",
            "1",
            DefinitionRef {
                kind: DefinitionKind::Workflow,
                id: "slow_flow".into(),
                version: "1".into(),
            },
        )
        .unwrap();
}

fn request(thread: &str) -> StartRun {
    StartRun::new(
        "parent",
        thread,
        Target::new(TargetKind::Agent, "parent"),
        json!("start"),
    )
}

async fn until<F: Fn(&ruza::Run) -> bool>(
    runtime: &Runtime,
    id: &ruza::RunId,
    predicate: F,
) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if predicate(&run) {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap()
}

async fn task(
    runtime: &Runtime,
    parent: &ruza::RunId,
    delivered: bool,
) -> ruza::harness::BackgroundTaskRecord {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let tasks = runtime.list_background_tasks(Some(parent)).await.unwrap();
            if let Some(task) = tasks.into_iter().find(|task| {
                if delivered {
                    task.inbox_id.is_some()
                } else {
                    task.task.run_id.is_some()
                }
            }) {
                return task;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap()
}

fn launch_response() -> String {
    fixture::sse(
        "",
        Some(("launch-call", json!({"input":{"payload":42}}))),
        false,
    )
    .replace("\"name\":\"effect\"", "\"name\":\"launch\"")
}

#[tokio::test]
async fn completion_reuses_parent_model_and_tool_subset_without_selector_reentry() {
    let fixture = fixture::ModelFixture::start(vec![
        launch_response(),
        fixture::sse("queued", None, false),
        fixture::sse("", Some(("followup", json!({}))), false),
        fixture::sse("delivered", None, false),
    ])
    .await;
    let selectors = Arc::new(AtomicUsize::new(0));
    let effects = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("work", "1", true, |_, input| Ok(input))
        .unwrap();
    let count = effects.clone();
    registry
        .register_tool::<Value, Value, _>("effect", "1", false, move |_, input| {
            count.fetch_add(1, Ordering::SeqCst);
            Ok(input)
        })
        .unwrap();
    registry
        .register_tool::<Value, Value, _>("forbidden", "1", false, |_, input| Ok(input))
        .unwrap();
    flow(&mut registry, "work");
    registry
        .register_agent(
            AgentDefinition::new(
                "parent",
                "1",
                AgentModel::Scripted {
                    turns: vec![ScriptedTurn::text("wrong default")],
                },
            )
            .with_tools(["launch", "effect", "forbidden"]),
        )
        .unwrap();
    let selected = ModelRef {
        id: "selected".into(),
        version: "1".into(),
    };
    registry
        .register_model_source(selected.clone(), "selected", fixture::model(&fixture.base))
        .unwrap();
    let calls = selectors.clone();
    registry
        .register_agent_selector(
            DefinitionRef {
                kind: DefinitionKind::Agent,
                id: "parent".into(),
                version: "1".into(),
            },
            [selected.clone()],
            move |_| {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(AgentSelection {
                    model: Some(selected.clone()),
                    tools: Some(vec!["launch".into(), "effect".into()]),
                })
            },
        )
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("frozen.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let parent = runtime.start(request(&thread.id)).await.unwrap();
    until(&runtime, &parent.id, |run| run.status == RunStatus::Success).await;
    let child = task(&runtime, &parent.id, false).await;
    let child_id = child.task.run_id.as_ref().unwrap();
    let waiting = until(&runtime, child_id, |run| run.status == RunStatus::Suspended).await;
    runtime
        .approve_tool_call(child_id, &waiting.pending_approvals[0].call_id)
        .await
        .unwrap();
    task(&runtime, &parent.id, true).await;
    let completion = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(id) = runtime.list_thread_inbox(&thread.id).await.unwrap()[0]
                .run_id
                .clone()
            {
                break id;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let finished = until(&runtime, &completion, |run| {
        run.status == RunStatus::Success
    })
    .await;
    assert_eq!(finished.output, Some(json!("delivered")));
    assert_eq!(selectors.load(Ordering::SeqCst), 1);
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert_eq!(
        runtime
            .list_background_tasks(Some(&parent.id))
            .await
            .unwrap()
            .len(),
        1
    );
    {
        let requests = fixture.requests.lock().unwrap();
        assert_eq!(requests.len(), 4);
        for body in requests.iter() {
            let tools: Vec<_> = body["tools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|tool| tool["name"].as_str().unwrap())
                .collect();
            assert!(tools.contains(&"launch") && tools.contains(&"effect"));
            assert!(!tools.contains(&"forbidden"));
        }
    }
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn child_unknown_result_is_not_delivered_until_explicit_resolution() {
    let fixture = fixture::ModelFixture::start(vec![
        launch_response(),
        fixture::sse("queued", None, false),
        fixture::sse("reconciled", None, false),
    ])
    .await;
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let observed = Arc::new(Notify::new());
    let count = Arc::new(AtomicUsize::new(0));
    let mut registry = Registry::new();
    let (start, finish, done, effects) = (
        entered.clone(),
        release.clone(),
        observed.clone(),
        count.clone(),
    );
    registry
        .register_async_tool::<Value, Value, _, _>("work", "1", false, move |_, input| {
            let (start, finish, done, effects) =
                (start.clone(), finish.clone(), done.clone(), effects.clone());
            async move {
                effects.fetch_add(1, Ordering::SeqCst);
                start.notify_one();
                finish.notified().await;
                done.notify_one();
                Ok(input)
            }
        })
        .unwrap();
    flow(&mut registry, "work");
    registry
        .register_agent(
            AgentDefinition::new("parent", "1", fixture::model(&fixture.base))
                .with_tools(["launch"]),
        )
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("unknown.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let parent = runtime.start(request(&thread.id)).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), entered.notified())
        .await
        .unwrap();
    let child = task(&runtime, &parent.id, false).await;
    let child_id = child.task.run_id.as_ref().unwrap();
    let unknown = runtime.cancel(child_id).await.unwrap();
    assert_eq!(unknown.status, RunStatus::OutcomeUnknown);
    until(&runtime, &parent.id, |run| run.status == RunStatus::Success).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        runtime
            .get_background_task(&child.task.id)
            .await
            .unwrap()
            .inbox_id
            .is_none()
    );
    assert!(
        runtime
            .list_thread_inbox(&thread.id)
            .await
            .unwrap()
            .is_empty()
    );
    runtime
        .resolve(
            child_id,
            &unknown.unknown_calls[0].call_id,
            Resolution::Completed {
                output: json!("confirmed"),
            },
        )
        .await
        .unwrap();
    let resolved = runtime.get_run(child_id).await.unwrap();
    assert_eq!(resolved.status, RunStatus::Canceled);
    assert!(resolved.unknown_calls.is_empty());
    let delivered = task(&runtime, &parent.id, true).await;
    assert_eq!(delivered.child_status, Some(RunStatus::Canceled));
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), observed.notified())
        .await
        .unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 1);
    let inbox = runtime.list_thread_inbox(&thread.id).await.unwrap();
    assert_eq!(inbox.len(), 1);
    let result: Value = serde_json::from_str(inbox[0].request.input.as_str().unwrap()).unwrap();
    assert_eq!(result["status"], "canceled");
    let completion = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let current = runtime.get_background_task(&child.task.id).await.unwrap();
            if let Some(id) = current.continuation_run_id {
                break id;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let resumed = until(&runtime, &completion, |run| {
        run.status == RunStatus::Success
    })
    .await;
    assert_eq!(resumed.output, Some(json!("reconciled")));
    assert_eq!(fixture.requests.lock().unwrap().len(), 3);
    assert_eq!(
        runtime.get_run(child_id).await.unwrap().status,
        RunStatus::Canceled
    );
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn child_and_completion_share_budget_and_exhausted_completion_settles_once() {
    budget_case(1).await;
    budget_case(2).await;
}

async fn budget_case(child_limit: u64) {
    let mut registry = Registry::new();
    let effects = Arc::new(AtomicUsize::new(0));
    let count = effects.clone();
    registry
        .register_tool::<Value, Value, _>("work", "1", true, move |_, input| {
            count.fetch_add(1, Ordering::SeqCst);
            Ok(input)
        })
        .unwrap();
    flow(&mut registry, "work");
    registry
        .register_agent(
            AgentDefinition::new(
                "parent",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("launch", "launch", json!({"input":{}})),
                        ScriptedTurn::text("queued"),
                    ],
                },
            )
            .with_tools(["launch"]),
        )
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("budget.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let parent = runtime
        .start_with_budget(
            request(&thread.id),
            BudgetSpec::new()
                .with_max_model_dispatches(2)
                .with_max_child_runs(child_limit)
                .with_max_tool_attempts(2),
        )
        .await
        .unwrap();
    until(&runtime, &parent.id, |run| run.status == RunStatus::Success).await;
    let child = task(&runtime, &parent.id, false).await;
    let child_id = child.task.run_id.as_ref().unwrap();
    let waiting = until(&runtime, child_id, |run| run.status == RunStatus::Suspended).await;
    runtime
        .approve_tool_call(child_id, &waiting.pending_approvals[0].call_id)
        .await
        .unwrap();
    task(&runtime, &parent.id, true).await;
    if child_limit == 1 {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let inbox = runtime.list_thread_inbox(&thread.id).await.unwrap();
                if inbox[0].status == ruza::harness::signal::ThreadInboxStatus::Cancelled {
                    assert!(inbox[0].run_id.is_none());
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let usage = runtime.get_budget_usage(&parent.id).await.unwrap().unwrap();
        assert_eq!(usage.child_runs, 1);
        assert_eq!(usage.model_dispatches, 2);
        // The usage summary finds the background run through its task.
        let summary = runtime.get_run_usage(&parent.id).await.unwrap();
        assert_eq!(summary.total.calls, 2);
        assert_eq!(summary.runs.len(), 2);
        assert_eq!(&summary.runs[1].run_id, child_id);
        assert_eq!(summary.runs[1].parent_run_id.as_ref(), Some(&parent.id));
        assert_eq!(
            runtime.get_budget_usage(child_id).await.unwrap().unwrap(),
            usage
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            runtime.list_thread_inbox(&thread.id).await.unwrap().len(),
            1
        );
        assert_eq!(runtime.list_runs(Some(&thread.id)).await.unwrap().len(), 1);
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
        return;
    }
    let completion = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(id) = runtime.list_thread_inbox(&thread.id).await.unwrap()[0]
                .run_id
                .clone()
            {
                break id;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let failed = until(&runtime, &completion, |run| run.status == RunStatus::Failed).await;
    assert!(
        failed
            .error
            .unwrap()
            .message
            .contains("max_model_dispatches")
    );
    let usage = runtime.get_budget_usage(&parent.id).await.unwrap().unwrap();
    assert_eq!(usage.root_run_id, parent.id);
    assert_eq!(usage.model_dispatches, 2);
    assert_eq!(usage.tool_attempts, 2);
    assert_eq!(usage.child_runs, 2);
    assert_eq!(
        runtime.get_budget_usage(child_id).await.unwrap().unwrap(),
        usage
    );
    assert_eq!(
        runtime
            .get_budget_usage(&completion)
            .await
            .unwrap()
            .unwrap(),
        usage
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        runtime.list_thread_inbox(&thread.id).await.unwrap().len(),
        1
    );
    assert_eq!(runtime.list_runs(Some(&thread.id)).await.unwrap().len(), 2);
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn cancel_parent_suppresses_child_delivery_even_when_child_result_races() {
    // The parent remains approval-blocked while cancellation and child approval contend.
    for _ in 0..4 {
        let mut registry = Registry::new();
        registry
            .register_tool::<Value, Value, _>("work", "1", true, |_, input| Ok(input))
            .unwrap();
        registry
            .register_tool::<Value, Value, _>("hold", "1", true, |_, input| Ok(input))
            .unwrap();
        flow(&mut registry, "work");
        registry
            .register_agent(
                AgentDefinition::new(
                    "parent",
                    "1",
                    AgentModel::Scripted {
                        turns: vec![
                            ScriptedTurn::tool_call("launch", "launch", json!({"input":{}})),
                            ScriptedTurn::tool_call("hold", "hold", json!({})),
                            ScriptedTurn::text("done"),
                        ],
                    },
                )
                .with_tools(["launch", "hold"]),
            )
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("cancel.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let parent = runtime.start(request(&thread.id)).await.unwrap();
        until(&runtime, &parent.id, |run| {
            run.status == RunStatus::Suspended
        })
        .await;
        let child = task(&runtime, &parent.id, false).await;
        let child_id = child.task.run_id.as_ref().unwrap();
        let waiting = until(&runtime, child_id, |run| run.status == RunStatus::Suspended).await;
        let (canceled, _) = tokio::join!(
            runtime.cancel(&parent.id),
            runtime.approve_tool_call(child_id, &waiting.pending_approvals[0].call_id)
        );
        assert_eq!(canceled.unwrap().status, RunStatus::Canceled);
        let delivered = task(&runtime, &parent.id, true).await;
        assert!(delivered.cancel_requested);
        let inbox = runtime.list_thread_inbox(&thread.id).await.unwrap();
        assert_eq!(inbox.len(), 1);
        assert_eq!(
            inbox[0].status,
            ruza::harness::signal::ThreadInboxStatus::Cancelled
        );
        assert!(inbox[0].run_id.is_none());
        assert_eq!(runtime.list_runs(Some(&thread.id)).await.unwrap().len(), 1);
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    }
}
