#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::{
    AgentDefinition, AgentModel, Error, NodeStatus, Registry, RunStatus, Runtime, ScriptedTurn,
    StartRun, Target, TargetKind, Workflow, WorkflowNode,
    processors::{self, ProcessorRef},
};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

async fn until(runtime: &Runtime, id: &ruza::RunId, expected: RunStatus) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == expected
                && (expected != RunStatus::Waiting
                    || !runtime.waits(id, true).await.unwrap().is_empty())
            {
                return run;
            }
            assert!(
                !matches!(
                    run.status,
                    RunStatus::Failed
                        | RunStatus::Canceled
                        | RunStatus::Tripwire
                        | RunStatus::OutcomeUnknown
                ),
                "unexpected terminal status: {run:?}"
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("timed out waiting for status")
}

#[tokio::test]
async fn timer_waiting_cancel_preserves_wait_domain_and_never_executes_effect() {
    let dir = tempfile::tempdir().unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let seen = count.clone();
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("effect", "1", false, move |_, input| {
            seen.fetch_add(1, Ordering::SeqCst);
            Ok(input)
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "timer",
            "1",
            WorkflowNode::sequence(
                "root",
                vec![
                    WorkflowNode::sleep_until(
                        "sleep",
                        (chrono::Utc::now() + chrono::Duration::milliseconds(1500)).to_rfc3339(),
                    ),
                    WorkflowNode::tool("effect", "effect"),
                ],
            ),
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("db.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "timer",
            thread.id,
            Target::new(TargetKind::Workflow, "timer"),
            json!(null),
        ))
        .await
        .unwrap();
    let waiting = until(&runtime, &run.id, RunStatus::Waiting).await;
    assert_eq!(serde_json::to_value(&waiting).unwrap()["status"], "waiting");
    let nodes = runtime.nodes(&run.id).await.unwrap();
    assert_eq!(
        nodes
            .iter()
            .find(|n| n.key.node_path.last().is_some_and(|part| part == "sleep"))
            .unwrap()
            .status,
        NodeStatus::Waiting
    );
    runtime.cancel(&run.id).await.unwrap();
    until(&runtime, &run.id, RunStatus::Canceled).await;
    // Outlast the original deadline so a timer surviving the cancel would have fired.
    tokio::time::sleep(Duration::from_millis(1600)).await;
    assert_eq!(
        runtime.get_run(&run.id).await.unwrap().status,
        RunStatus::Canceled
    );
    let waits = runtime.waits(&run.id, false).await.unwrap();
    assert_eq!(waits.len(), 1);
    assert_eq!(waits[0].status, ruza::suspension::WaitStatus::Cancelled);
    assert_eq!(count.load(Ordering::SeqCst), 0);
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test]
async fn mixed_approval_input_timer_prefers_suspended_then_waiting() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("approve", "1", true, |_, input| Ok(input))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "mixed",
            "1",
            WorkflowNode::Parallel {
                id: "root".into(),
                max_concurrency: 3,
                branches: vec![
                    WorkflowNode::tool("approval", "approve"),
                    WorkflowNode::wait_input::<String>("input", "Please enter input"),
                    WorkflowNode::sleep_until(
                        "timer",
                        (chrono::Utc::now() + chrono::Duration::hours(1)).to_rfc3339(),
                    ),
                ],
            },
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("db.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "mixed",
            thread.id,
            Target::new(TargetKind::Workflow, "mixed"),
            json!(null),
        ))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = runtime.get_run(&run.id).await.unwrap();
            if current.status == RunStatus::Suspended
                && current.pending_approvals.len() == 1
                && runtime.waits(&run.id, true).await.unwrap().len() == 2
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let nodes = runtime.nodes(&run.id).await.unwrap();
    for (id, status) in [
        ("approval", NodeStatus::Suspended),
        ("input", NodeStatus::Suspended),
        ("timer", NodeStatus::Waiting),
    ] {
        assert_eq!(
            nodes
                .iter()
                .find(|n| n.key.node_path.last().is_some_and(|part| part == id))
                .unwrap()
                .status,
            status
        );
    }
    let current = runtime.get_run(&run.id).await.unwrap();
    runtime
        .approve_tool_call(&current.id, &current.pending_approvals[0].call_id)
        .await
        .unwrap();
    let waits = runtime.waits(&run.id, true).await.unwrap();
    let input = waits
        .iter()
        .find(|w| matches!(w.condition, ruza::suspension::WaitCondition::Input { .. }))
        .unwrap();
    runtime
        .resume(
            &input.run_id,
            ruza::ResumeRequest::new(&input.id, json!("answer"))
                .with_node_instance_id(&input.node_instance_id),
        )
        .await
        .unwrap();
    until(&runtime, &run.id, RunStatus::Waiting).await;
    runtime.cancel(&run.id).await.unwrap();
    until(&runtime, &run.id, RunStatus::Canceled).await;
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test]
async fn unselected_branch_only_persists_direct_skipped_root_without_effects() {
    let dir = tempfile::tempdir().unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let seen = count.clone();
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, bool, _>("predicate", "1", false, |_, _| Ok(true))
        .unwrap();
    registry
        .register_tool::<Value, Value, _>("effect", "1", false, move |_, value| {
            seen.fetch_add(1, Ordering::SeqCst);
            Ok(value)
        })
        .unwrap();
    registry
        .register_tool::<Value, Value, _>("identity", "1", false, |_, value| Ok(value))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "branch",
            "1",
            WorkflowNode::Branch {
                id: "root".into(),
                predicate: Box::new(WorkflowNode::tool("predicate", "predicate")),
                on_true: Box::new(WorkflowNode::tool("selected", "identity")),
                on_false: Box::new(WorkflowNode::sequence(
                    "unselected",
                    vec![WorkflowNode::tool("hidden-effect", "effect")],
                )),
            },
        ))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("db.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "branch",
            thread.id,
            Target::new(TargetKind::Workflow, "branch"),
            json!({}),
        ))
        .await
        .unwrap();
    until(&runtime, &run.id, RunStatus::Success).await;
    let nodes = runtime.nodes(&run.id).await.unwrap();
    assert_eq!(
        nodes
            .iter()
            .find(|n| n
                .key
                .node_path
                .last()
                .is_some_and(|part| part == "unselected"))
            .unwrap()
            .status,
        NodeStatus::Skipped
    );
    assert!(!nodes.iter().any(|n| {
        n.key
            .node_path
            .last()
            .is_some_and(|part| part == "hidden-effect")
    }));
    assert_eq!(count.load(Ordering::SeqCst), 0);
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test]
async fn explicit_processor_abort_is_durable_tripwire_for_root_and_nested_stages() {
    for nested in [false, true] {
        for output in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join("db.sqlite");
            let count = Arc::new(AtomicUsize::new(0));
            let seen = count.clone();
            let mut registry = Registry::new();
            registry
                .register_processor("guard", "1", json!({"type":"object"}), move |_, _, _| {
                    seen.fetch_add(1, Ordering::SeqCst);
                    Err(processors::abort())
                })
                .unwrap();
            let references = vec![ProcessorRef::new("guard", "1", json!({}))];
            let agent = AgentDefinition::new(
                "guarded",
                "1",
                AgentModel::Scripted {
                    turns: vec![ScriptedTurn::text("private-raw-output")],
                },
            );
            let agent = if output {
                agent.with_output_processors(references)
            } else {
                agent.with_input_processors(references)
            };
            registry.register_agent(agent).unwrap();
            registry
                .register_workflow(Workflow::new(
                    "nested",
                    "1",
                    WorkflowNode::Agent {
                        id: "agent".into(),
                        agent_id: "guarded".into(),
                        version: "1".into(),
                    },
                ))
                .unwrap();
            let runtime = Runtime::open(&db, registry.clone()).await.unwrap();
            let thread = runtime.create_thread(None, None).await.unwrap();
            let target = if nested {
                Target::new(TargetKind::Workflow, "nested")
            } else {
                Target::new(TargetKind::Agent, "guarded")
            };
            let request = StartRun::new("abort", thread.id, target, json!("input"));
            let run = runtime.start(request.clone()).await.unwrap();
            let stopped = until(&runtime, &run.id, RunStatus::Tripwire).await;
            assert!(stopped.suspended.is_empty());
            assert!(stopped.suspend_payload.is_none());
            if !nested {
                assert_eq!(
                    serde_json::to_value(&stopped).unwrap()["finish_reason"],
                    "tripwire"
                );
            }
            assert_eq!(
                serde_json::to_value(&stopped).unwrap()["status"],
                "tripwire"
            );
            assert!(
                runtime
                    .nodes(&run.id)
                    .await
                    .unwrap()
                    .iter()
                    .any(|n| n.status == NodeStatus::Failed)
            );
            let events = runtime.events(&run.id, 0, 100).await.unwrap();
            assert!(!events.events.is_empty());
            assert!(
                !serde_json::to_string(&events)
                    .unwrap()
                    .contains("private-raw-output")
            );
            assert_eq!(runtime.start(request.clone()).await.unwrap().id, run.id);
            assert_eq!(count.load(Ordering::SeqCst), 1);
            runtime.shutdown(Duration::from_secs(2)).await.unwrap();
            drop(runtime);
            workspace_support::wait_for_release(&db).await;
            let runtime = Runtime::open(&db, registry).await.unwrap();
            assert_eq!(
                runtime.get_run(&run.id).await.unwrap().status,
                RunStatus::Tripwire
            );
            assert_eq!(runtime.start(request).await.unwrap().id, run.id);
            assert_eq!(count.load(Ordering::SeqCst), 1);
            runtime.shutdown(Duration::from_secs(2)).await.unwrap();
        }
    }
}

#[tokio::test]
async fn ordinary_processor_error_and_panic_never_become_tripwire() {
    for nested in [false, true] {
        for output in [false, true] {
            for panic in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let mut registry = Registry::new();
                registry
                    .register_processor("guard", "1", json!({"type":"object"}), move |_, _, _| {
                        assert!(!panic, "test processor panic");
                        Err(Error::Invalid("normal processor error".into()))
                    })
                    .unwrap();
                let references = vec![ProcessorRef::new("guard", "1", json!({}))];
                let agent = AgentDefinition::new(
                    "guarded",
                    "1",
                    AgentModel::Scripted {
                        turns: vec![ScriptedTurn::text("done")],
                    },
                );
                registry
                    .register_agent(if output {
                        agent.with_output_processors(references)
                    } else {
                        agent.with_input_processors(references)
                    })
                    .unwrap();
                registry
                    .register_workflow(Workflow::new(
                        "nested",
                        "1",
                        WorkflowNode::Agent {
                            id: "agent".into(),
                            agent_id: "guarded".into(),
                            version: "1".into(),
                        },
                    ))
                    .unwrap();
                let runtime = Runtime::open(dir.path().join("db.sqlite"), registry)
                    .await
                    .unwrap();
                let thread = runtime.create_thread(None, None).await.unwrap();
                let target = if nested {
                    Target::new(TargetKind::Workflow, "nested")
                } else {
                    Target::new(TargetKind::Agent, "guarded")
                };
                let result = runtime
                    .start(StartRun::new("failure", thread.id, target, json!("input")))
                    .await;
                if nested || output {
                    let run = result.unwrap();
                    until(&runtime, &run.id, RunStatus::Failed).await;
                } else {
                    assert!(
                        matches!(result, Err(Error::Invalid(_))),
                        "root input should preserve original admission error: {result:?}"
                    );
                }
                runtime.shutdown(Duration::from_secs(2)).await.unwrap();
            }
        }
    }
}

fn tripwire_crash_registry(dir: &std::path::Path) -> Registry {
    let mut registry = Registry::new();
    let effect = dir.join("effect");
    registry
        .register_async_tool::<Value, Value, _, _>("pending", "1", false, move |_, _| {
            let effect = effect.clone();
            async move {
                use std::io::Write;
                writeln!(
                    std::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(effect)
                        .unwrap(),
                    "once"
                )
                .unwrap();
                std::future::pending::<()>().await;
                Ok(Value::Null)
            }
        })
        .unwrap();
    let effect = dir.join("effect");
    registry
        .register_async_tool::<Value, Value, _, _>("gate", "1", false, move |_, input| {
            let effect = effect.clone();
            async move {
                while !effect.exists() {
                    tokio::task::yield_now().await;
                }
                Ok(input)
            }
        })
        .unwrap();
    let aborts = dir.join("aborts");
    registry
        .register_processor("guard", "1", json!({"type":"object"}), move |_, _, _| {
            use std::io::Write;
            writeln!(
                std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&aborts)
                    .unwrap(),
                "once"
            )
            .unwrap();
            Err(processors::abort())
        })
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "guarded",
                "1",
                AgentModel::Scripted {
                    turns: vec![ScriptedTurn::text("unused")],
                },
            )
            .with_input_processors(vec![ProcessorRef::new("guard", "1", json!({}))]),
        )
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "parallel",
            "1",
            WorkflowNode::Parallel {
                id: "root".into(),
                max_concurrency: 2,
                branches: vec![
                    WorkflowNode::tool("pending", "pending"),
                    WorkflowNode::sequence(
                        "guard-branch",
                        vec![
                            WorkflowNode::tool("gate", "gate"),
                            WorkflowNode::Agent {
                                id: "agent".into(),
                                agent_id: "guarded".into(),
                                version: "1".into(),
                            },
                        ],
                    ),
                ],
            },
        ))
        .unwrap();
    registry
}

#[test]
#[ignore]
fn tripwire_parallel_crash_harness() {
    let Ok(dir) = std::env::var("RUZA_TRIPWIRE_DIR") else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    let action = std::env::var("RUZA_TRIPWIRE_ACTION").unwrap();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let runtime = Runtime::open(dir.join("db.sqlite"), tripwire_crash_registry(&dir))
            .await
            .unwrap();
        if action == "prepare" {
            let thread = runtime.create_thread(None, None).await.unwrap();
            let run = runtime
                .start(StartRun::new(
                    "parallel",
                    thread.id,
                    Target::new(TargetKind::Workflow, "parallel"),
                    json!({}),
                ))
                .await
                .unwrap();
            std::fs::write(dir.join("run"), run.id.as_str()).unwrap();
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let nodes = runtime.nodes(&run.id).await.unwrap();
                    if nodes.iter().any(|n| {
                        n.key.node_path.last().is_some_and(|p| p == "agent")
                            && n.status == NodeStatus::Failed
                    }) && nodes.iter().any(|n| {
                        n.key.node_path.last().is_some_and(|p| p == "pending")
                            && n.status == NodeStatus::Running
                    }) {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            // At this point the Tripwire intent is persisted while another branch still holds a started tool.
            std::fs::write(dir.join("ready"), "ready").unwrap();
            std::future::pending::<()>().await;
        }
        let run_id = ruza::RunId::from(std::fs::read_to_string(dir.join("run")).unwrap());
        if action == "resolve" {
            until(&runtime, &run_id, RunStatus::OutcomeUnknown).await;
            let events = runtime.events(&run_id, 0, 100).await.unwrap();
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
                    &run_id,
                    call_id,
                    ruza::Resolution::Completed { output: json!({}) },
                )
                .await
                .unwrap();
        }
        until(&runtime, &run_id, RunStatus::Tripwire).await;
        assert_eq!(
            std::fs::read_to_string(dir.join("effect")).unwrap(),
            "once\n"
        );
        assert_eq!(
            std::fs::read_to_string(dir.join("aborts")).unwrap(),
            "once\n"
        );
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    });
}

struct TripwireChild(std::process::Child);
impl Drop for TripwireChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn spawn_tripwire_child(dir: &std::path::Path, action: &str) -> TripwireChild {
    TripwireChild(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "tripwire_parallel_crash_harness",
                "--nocapture",
            ])
            .env("RUZA_TRIPWIRE_DIR", dir)
            .env("RUZA_TRIPWIRE_ACTION", action)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::inherit())
            .spawn()
            .unwrap(),
    )
}
#[test]
fn parallel_tripwire_survives_sigkill_and_unknown_effect_resolution() {
    let dir = tempfile::tempdir().unwrap();
    let mut child = spawn_tripwire_child(dir.path(), "prepare");
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while !dir.path().join("ready").exists() {
        assert!(
            child.0.try_wait().unwrap().is_none(),
            "subprocess exited prematurely"
        );
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for crash window"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    for action in ["resolve", "verify"] {
        let mut child = spawn_tripwire_child(dir.path(), action);
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                assert!(status.success(), "recovery subprocess failed: {status}");
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "recovery subprocess timed out"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}
