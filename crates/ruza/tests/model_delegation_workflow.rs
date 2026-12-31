//! The scripted model only drives real SDK delegation; it is not a real-provider or cross-device acceptance test.
#[path = "support/workspace.rs"]
mod workspace_support;

use ruza::{
    AgentDefinition, AgentModel, DefinitionKind, DefinitionRef, Registry, RunStatus, Runtime,
    ScriptedTurn, StartRun, Target, TargetKind, Workflow, WorkflowNode,
};
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct ToolInput {
    value: String,
}

fn agent_node(id: &str) -> WorkflowNode {
    WorkflowNode::Agent {
        id: id.into(),
        agent_id: "parent".into(),
        version: "1".into(),
    }
}

fn registry(shape: &str, effects: Arc<AtomicUsize>, mixed: bool) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<ToolInput, String, _>("confirm", "1", true, move |_, input| {
            effects.fetch_add(1, Ordering::SeqCst);
            Ok(input.value)
        })
        .unwrap();
    registry
        .register_tool::<ToolInput, String, _>("gate", "1", true, |_, input| Ok(input.value))
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "child",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("confirm", "confirm", json!({"value":"work"})),
                        ScriptedTurn::text("child done"),
                    ],
                },
            )
            .with_tools(["confirm"]),
        )
        .unwrap();
    let binding = registry
        .local_delegate_binding(
            "child",
            &DefinitionRef {
                kind: DefinitionKind::Agent,
                id: "child".into(),
                version: "1".into(),
            },
        )
        .unwrap();
    let mut turn = ScriptedTurn::tool_call("child", "delegate_child", json!({"input":"work"}));
    if mixed {
        turn = turn.with_tool_call("gate", "gate", json!({"value":"parent gate"}));
    }
    registry
        .register_agent(
            AgentDefinition::new(
                "parent",
                "1",
                AgentModel::Scripted {
                    turns: vec![turn, ScriptedTurn::text("parent done")],
                },
            )
            .with_tools(if mixed { vec!["gate"] } else { vec![] })
            .with_delegates(vec![binding]),
        )
        .unwrap();
    let root = match shape {
        "parallel" => WorkflowNode::Parallel {
            id: "root".into(),
            branches: vec![agent_node("first"), agent_node("second")],
            max_concurrency: 1,
        },
        "nested" => {
            registry
                .register_workflow(Workflow::new(
                    "inner",
                    "1",
                    WorkflowNode::sequence(
                        "sequence",
                        vec![
                            WorkflowNode::map("items", "/items"),
                            WorkflowNode::for_each("each", agent_node("parent"), 1),
                        ],
                    ),
                ))
                .unwrap();
            WorkflowNode::Workflow {
                id: "nested".into(),
                workflow_id: "inner".into(),
                version: "1".into(),
            }
        }
        _ => agent_node("only"),
    };
    registry
        .register_workflow(Workflow::new("workflow", "1", root))
        .unwrap();
    registry
}

async fn until_status(runtime: &Runtime, id: &ruza::RunId, status: RunStatus) -> ruza::Run {
    let result = tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == status {
                return run;
            }
            assert!(
                !matches!(run.status, RunStatus::Failed | RunStatus::OutcomeUnknown),
                "run error: {run:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    match result {
        Ok(run) => run,
        Err(_) => panic!(
            "run {id} did not reach {status:?}: run={:?}, nodes={:?}",
            runtime.get_run(id).await.unwrap(),
            runtime.nodes(id).await.unwrap()
        ),
    }
}

async fn pending_child(runtime: &Runtime, parent: &ruza::RunId) -> ruza::Run {
    let result = tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            let children = runtime.child_invocations(parent).await.unwrap();
            for child in children.into_iter().filter(|child| !child.applied) {
                if let Some(receipt) = child.snapshot.and_then(|snapshot| snapshot.receipt) {
                    let run = runtime.get_run(&receipt.child_run_id).await.unwrap();
                    if run.status == RunStatus::Suspended && !run.pending_approvals.is_empty() {
                        return run;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    match result {
        Ok(run) => run,
        Err(_) => panic!(
            "child approval timed out: run={:?}, nodes={:?}, children={:?}",
            runtime.get_run(parent).await.unwrap(),
            runtime.nodes(parent).await.unwrap(),
            runtime.child_invocations(parent).await.unwrap()
        ),
    }
}

async fn start(runtime: &Runtime) -> ruza::Run {
    let thread = runtime.create_thread(None, None).await.unwrap();
    runtime
        .start(StartRun::new(
            "workflow-model-delegate",
            thread.id,
            Target::new(TargetKind::Workflow, "workflow"),
            json!({"items":["first", "second"]}),
        ))
        .await
        .unwrap()
}

#[tokio::test]
async fn parallel_and_nested_foreach_rebuild_child_slots_after_reopen() {
    for shape in ["parallel", "nested"] {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("workspace.sqlite");
        let effects = Arc::new(AtomicUsize::new(0));
        let runtime = Runtime::open(&db, registry(shape, effects.clone(), false))
            .await
            .unwrap();
        let parent = start(&runtime).await;
        let first = pending_child(&runtime, &parent.id).await;
        // Child-side approval is a human boundary; the workflow must not reproject it as a plain network wait.
        until_status(&runtime, &parent.id, RunStatus::Suspended).await;
        // After several coordination rounds there is still exactly one child, proving the wait did not release a parallel slot.
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(
            runtime.child_invocations(&parent.id).await.unwrap().len(),
            1
        );
        assert_ne!(
            runtime.get_run(&parent.id).await.unwrap().status,
            RunStatus::Success
        );
        runtime.shutdown(Duration::from_secs(3)).await.unwrap();
        drop(runtime);
        workspace_support::wait_for_release(&db).await;

        let runtime = Runtime::open(&db, registry(shape, effects.clone(), false))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(
            runtime.child_invocations(&parent.id).await.unwrap().len(),
            1
        );
        runtime
            .approve_tool_call(&first.id, &first.pending_approvals[0].call_id)
            .await
            .unwrap();
        let second = pending_child(&runtime, &parent.id).await;
        assert_ne!(first.id, second.id);
        let children = runtime.child_invocations(&parent.id).await.unwrap();
        assert_eq!(children.len(), 2);
        assert_eq!(children.iter().filter(|child| child.applied).count(), 1);
        assert_ne!(
            runtime.get_run(&parent.id).await.unwrap().status,
            RunStatus::Success
        );
        runtime
            .approve_tool_call(&second.id, &second.pending_approvals[0].call_id)
            .await
            .unwrap();
        let done = until_status(&runtime, &parent.id, RunStatus::Success).await;
        let expected = if shape == "parallel" {
            json!({"first":"parent done","second":"parent done"})
        } else {
            json!(["parent done", "parent done"])
        };
        assert_eq!(done.output, Some(expected));
        assert_eq!(effects.load(Ordering::SeqCst), 2);
        assert!(
            runtime
                .child_invocations(&parent.id)
                .await
                .unwrap()
                .iter()
                .all(|child| child.applied)
        );
        runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    }
}

#[tokio::test]
async fn cancel_workflow_drains_model_children_before_terminal_status() {
    let dir = tempfile::tempdir().unwrap();
    let effects = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(
        dir.path().join("workspace.sqlite"),
        registry("parallel", effects.clone(), false),
    )
    .await
    .unwrap();
    let parent = start(&runtime).await;
    let child = pending_child(&runtime, &parent.id).await;
    runtime.cancel(&parent.id).await.unwrap();
    until_status(&runtime, &parent.id, RunStatus::Canceled).await;
    until_status(&runtime, &child.id, RunStatus::Canceled).await;
    let children = runtime.child_invocations(&parent.id).await.unwrap();
    assert_eq!(children.len(), 1);
    assert!(children[0].cancel_requested);
    assert!(children[0].applied);
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn occupied_agent_can_resume_approved_tool_at_parallel_limit_one() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(
        dir.path().join("workspace.sqlite"),
        registry("parallel", Arc::new(AtomicUsize::new(0)), true),
    )
    .await
    .unwrap();
    let parent = start(&runtime).await;
    let child = pending_child(&runtime, &parent.id).await;
    let suspended = until_status(&runtime, &parent.id, RunStatus::Suspended).await;
    let gate = suspended
        .pending_approvals
        .iter()
        .find(|approval| approval.tool_id == "gate")
        .unwrap();
    runtime
        .approve_tool_call(&parent.id, &gate.call_id)
        .await
        .unwrap();
    // A slot already held by this run must not block recovery: require the real tool result, not just an admitted approval.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if runtime
                .events(&parent.id, 0, 100)
                .await
                .unwrap()
                .events
                .iter()
                .any(|event| {
                    event.event_type == "tool-result"
                        && event.payload["tool_call_id"] == gate.call_id
                })
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        runtime.child_invocations(&parent.id).await.unwrap().len(),
        1
    );
    runtime
        .approve_tool_call(&child.id, &child.pending_approvals[0].call_id)
        .await
        .unwrap();
    let second = pending_child(&runtime, &parent.id).await;
    assert_ne!(child.id, second.id);
    let suspended = until_status(&runtime, &parent.id, RunStatus::Suspended).await;
    let gate = suspended
        .pending_approvals
        .iter()
        .find(|approval| approval.tool_id == "gate")
        .unwrap();
    runtime
        .approve_tool_call(&parent.id, &gate.call_id)
        .await
        .unwrap();
    runtime
        .approve_tool_call(&second.id, &second.pending_approvals[0].call_id)
        .await
        .unwrap();
    until_status(&runtime, &parent.id, RunStatus::Success).await;
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn ordinary_suspended_agent_releases_slot_for_another_branch() {
    let mut registry = Registry::new();
    registry
        .register_tool::<ToolInput, String, _>("gate", "1", true, |_, input| Ok(input.value))
        .unwrap();
    registry
        .register_tool::<serde_json::Value, String, _>("sibling", "1", false, |_, _| {
            Ok("sibling done".into())
        })
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "parent",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("gate", "gate", json!({"value":"approval"})),
                        ScriptedTurn::text("approved"),
                    ],
                },
            )
            .with_tools(["gate"]),
        )
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "workflow",
            "1",
            WorkflowNode::Parallel {
                id: "root".into(),
                branches: vec![
                    agent_node("approval"),
                    WorkflowNode::tool("sibling", "sibling"),
                ],
                max_concurrency: 1,
            },
        ))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
        .await
        .unwrap();
    let parent = start(&runtime).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if runtime.nodes(&parent.id).await.unwrap().iter().any(|node| {
                node.key.node_path == ["root", "sibling"]
                    && node.status == ruza::NodeStatus::Success
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let suspended = until_status(&runtime, &parent.id, RunStatus::Suspended).await;
    assert_eq!(suspended.pending_approvals.len(), 1);
    runtime
        .approve_tool_call(&parent.id, &suspended.pending_approvals[0].call_id)
        .await
        .unwrap();
    let done = until_status(&runtime, &parent.id, RunStatus::Success).await;
    assert_eq!(
        done.output,
        Some(json!({"approval":"approved","sibling":"sibling done"}))
    );
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}
