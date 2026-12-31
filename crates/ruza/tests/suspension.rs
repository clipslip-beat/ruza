#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::{Registry, RunStatus, Runtime, StartRun, Target, TargetKind, Workflow, WorkflowNode};
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

fn registry(dir: &Path) -> Registry {
    let mut registry = Registry::new();
    let effect = dir.join("effect");
    registry
        .register_tool::<String, String, _>("effect", "1", false, move |_, input| {
            writeln!(
                fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&effect)
                    .unwrap(),
                "once"
            )
            .unwrap();
            Ok(input)
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "flow",
            "1",
            WorkflowNode::sequence(
                "root",
                vec![
                    WorkflowNode::wait_input::<String>("ask", "Please enter input"),
                    WorkflowNode::tool("effect", "effect"),
                ],
            ),
        ))
        .unwrap();
    registry
}
async fn until(runtime: &Runtime, id: &ruza::RunId, status: RunStatus) -> ruza::Run {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let run = runtime.get_run(id).await.unwrap();
        if run.status == status
            && (status != RunStatus::Waiting || !runtime.waits(id, true).await.unwrap().is_empty())
        {
            return run;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for status: {:?} {:?}",
            run.status,
            run.error
        );
        tokio::task::yield_now().await;
    }
}
#[test]
#[ignore]
fn wait_harness() {
    let Ok(dir) = std::env::var("RUZA_WAIT_DIR") else {
        return;
    };
    let dir = PathBuf::from(dir);
    let action = std::env::var("RUZA_WAIT_ACTION").unwrap();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let runtime = Runtime::open(dir.join("workspace.sqlite"), registry(&dir))
            .await
            .unwrap();
        if action == "prepare" {
            let thread = runtime.create_thread(None, None).await.unwrap();
            let run = runtime
                .start(StartRun::new(
                    "request",
                    thread.id,
                    Target::new(TargetKind::Workflow, "flow"),
                    json!("initial"),
                ))
                .await
                .unwrap();
            until(&runtime, &run.id, RunStatus::Suspended).await;
            let waits = runtime.waits(&run.id, true).await.unwrap();
            assert_eq!(waits.len(), 1);
            assert!(!dir.join("effect").exists());
            fs::write(
                dir.join("ids.json"),
                serde_json::to_vec(&json!({"run":run.id,"wait":waits[0].id})).unwrap(),
            )
            .unwrap();
            runtime.shutdown(Duration::from_secs(2)).await.unwrap();
            return;
        }
        let ids: Value = serde_json::from_slice(&fs::read(dir.join("ids.json")).unwrap()).unwrap();
        let run_id = &ruza::RunId::from(ids["run"].as_str().unwrap());
        let wait_id = ids["wait"].as_str().unwrap();
        assert_eq!(runtime.waits(run_id, true).await.unwrap()[0].id, wait_id);
        assert!(matches!(
            runtime
                .resume(run_id, ruza::ResumeRequest::new(wait_id, json!(42)))
                .await,
            Err(ruza::Error::Invalid(_))
        ));
        assert_eq!(runtime.waits(run_id, true).await.unwrap().len(), 1);
        assert!(!dir.join("effect").exists());
        runtime
            .resume(
                run_id,
                ruza::ResumeRequest::from_data(wait_id, "answer").unwrap(),
            )
            .await
            .unwrap();
        runtime
            .resume(run_id, ruza::ResumeRequest::new(wait_id, json!("answer")))
            .await
            .unwrap();
        assert!(matches!(
            runtime
                .resume(
                    run_id,
                    ruza::ResumeRequest::new(wait_id, json!("different"))
                )
                .await,
            Err(ruza::Error::Conflict(_))
        ));
        let run = until(&runtime, run_id, RunStatus::Success).await;
        assert_eq!(run.output, Some(json!("answer")));
        assert_eq!(fs::read_to_string(dir.join("effect")).unwrap(), "once\n");
        let events = runtime.events(run_id, 0, 100).await.unwrap();
        assert_eq!(
            events
                .events
                .iter()
                .filter(|event| event.event_type == "workflow-step-suspended")
                .count(),
            1
        );
        assert_eq!(
            events
                .events
                .iter()
                .filter(|event| event.event_type == "ruza-wait-resumed")
                .count(),
            1
        );
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    });
}
struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn run_child(dir: &Path, action: &str) {
    let mut child = Process(
        Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", "wait_harness", "--nocapture"])
            .env("RUZA_WAIT_DIR", dir)
            .env("RUZA_WAIT_ACTION", action)
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            assert!(status.success(), "wait test subprocess failed: {status}");
            return;
        }
        assert!(Instant::now() < deadline, "wait test subprocess timed out");
        std::thread::sleep(Duration::from_millis(10));
    }
}
#[test]
fn input_wait_survives_process_restart_and_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    run_child(dir.path(), "prepare");
    assert!(!dir.path().join("effect").exists());
    run_child(dir.path(), "resume");
    assert_eq!(
        fs::read_to_string(dir.path().join("effect")).unwrap(),
        "once\n"
    );
}

#[tokio::test]
async fn repeated_waits_use_distinct_tickets() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = Registry::new();
        let count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        registry
            .register_tool::<String, bool, _>("done", "1", false, move |_, _| {
                Ok(count.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 1)
            })
            .unwrap();
        registry
            .register_workflow(Workflow::new(
                "repeat",
                "1",
                WorkflowNode::DoUntil {
                    id: "loop".into(),
                    body: Box::new(WorkflowNode::wait_input::<String>(
                        "ask",
                        "Please enter input",
                    )),
                    condition: Box::new(WorkflowNode::tool("until", "done")),
                    max_iterations: 2,
                },
            ))
            .unwrap();
        let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                "repeat",
                thread.id,
                Target::new(TargetKind::Workflow, "repeat"),
                json!("initial"),
            ))
            .await
            .unwrap();
        until(&runtime, &run.id, RunStatus::Suspended).await;
        let first = runtime.waits(&run.id, true).await.unwrap()[0].id.clone();
        runtime
            .resume(
                &run.id,
                ruza::ResumeRequest::from_data(&first, "one").unwrap(),
            )
            .await
            .unwrap();
        let second = loop {
            let waits = runtime.waits(&run.id, true).await.unwrap();
            if let Some(wait) = waits.first()
                && wait.id != first
            {
                break wait.id.clone();
            }
            tokio::task::yield_now().await;
        };
        runtime
            .resume(
                &run.id,
                ruza::ResumeRequest::from_data(&second, "two").unwrap(),
            )
            .await
            .unwrap();
        until(&runtime, &run.id, RunStatus::Success).await;
        assert_ne!(first, second);
        assert_eq!(runtime.waits(&run.id, false).await.unwrap().len(), 2);
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    })
    .await
    .expect("loop wait test timed out");
}

#[tokio::test]
async fn parallel_wait_and_approval_remain_independent() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = Registry::new();
        registry
            .register_tool::<String, String, _>("approve", "1", true, |_, value| Ok(value))
            .unwrap();
        registry
            .register_workflow(Workflow::new(
                "parallel",
                "1",
                WorkflowNode::Parallel {
                    id: "root".into(),
                    branches: vec![
                        WorkflowNode::wait_input::<String>("ask", "Please enter input"),
                        WorkflowNode::tool("approve", "approve"),
                    ],
                    max_concurrency: 2,
                },
            ))
            .unwrap();
        let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                "parallel",
                thread.id,
                Target::new(TargetKind::Workflow, "parallel"),
                json!("input"),
            ))
            .await
            .unwrap();
        let (wait_id, approval_id) = loop {
            let run = runtime.get_run(&run.id).await.unwrap();
            let waits = runtime.waits(&run.id, true).await.unwrap();
            if let (Some(wait), Some(approval)) = (waits.first(), run.pending_approvals.first()) {
                break (wait.id.clone(), approval.call_id.clone());
            }
            tokio::task::yield_now().await;
        };
        runtime
            .resume(
                &run.id,
                ruza::ResumeRequest::from_data(&wait_id, "answer").unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            runtime.get_run(&run.id).await.unwrap().pending_approvals[0].call_id,
            approval_id
        );
        runtime
            .approve_tool_call(&run.id, &approval_id)
            .await
            .unwrap();
        until(&runtime, &run.id, RunStatus::Success).await;
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    })
    .await
    .expect("parallel wait test timed out");
}

#[tokio::test]
async fn unknown_allows_wait_consumption_but_stop_cancels_it() {
    for stop in [false, true] {
        tokio::time::timeout(Duration::from_secs(10), async {
            let dir = tempfile::tempdir().unwrap();
            let release = std::sync::Arc::new(tokio::sync::Notify::new());
            let entered = std::sync::Arc::new(tokio::sync::Notify::new());
            let mut registry = Registry::new();
            let signal = release.clone();
            let started = entered.clone();
            registry
                .register_async_tool::<String, String, _, _>(
                    "effect",
                    "1",
                    false,
                    move |_, input| {
                        let signal = signal.clone();
                        let started = started.clone();
                        async move {
                            started.notify_one();
                            signal.notified().await;
                            Err(ruza::Error::Internal(format!(
                                "outcome unknown: {}",
                                input.len()
                            )))
                        }
                    },
                )
                .unwrap();
            registry
                .register_workflow(Workflow::new(
                    "mixed",
                    "1",
                    WorkflowNode::Parallel {
                        id: "root".into(),
                        branches: vec![
                            WorkflowNode::wait_input::<String>("ask", "Please enter input"),
                            WorkflowNode::tool("effect", "effect"),
                        ],
                        max_concurrency: 2,
                    },
                ))
                .unwrap();
            let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
                .await
                .unwrap();
            let thread = runtime.create_thread(None, None).await.unwrap();
            let run = runtime
                .start(StartRun::new(
                    "mixed",
                    thread.id,
                    Target::new(TargetKind::Workflow, "mixed"),
                    json!("input"),
                ))
                .await
                .unwrap();
            entered.notified().await;
            let wait_id = loop {
                if let Some(wait) = runtime.waits(&run.id, true).await.unwrap().first() {
                    break wait.id.clone();
                }
                tokio::task::yield_now().await;
            };
            if stop {
                assert_eq!(
                    runtime.cancel(&run.id).await.unwrap().status,
                    RunStatus::OutcomeUnknown
                );
                assert!(runtime.waits(&run.id, true).await.unwrap().is_empty());
                assert!(matches!(
                    runtime
                        .resume(
                            &run.id,
                            ruza::ResumeRequest::from_data(&wait_id, "answer").unwrap()
                        )
                        .await,
                    Err(ruza::Error::Conflict(_))
                ));
                release.notify_one();
            } else {
                release.notify_one();
                until(&runtime, &run.id, RunStatus::OutcomeUnknown).await;
                assert_eq!(
                    runtime
                        .resume(
                            &run.id,
                            ruza::ResumeRequest::from_data(&wait_id, "answer").unwrap()
                        )
                        .await
                        .unwrap()
                        .status,
                    RunStatus::OutcomeUnknown
                );
                assert!(runtime.waits(&run.id, true).await.unwrap().is_empty());
            }
            let events = runtime.events(&run.id, 0, 100).await.unwrap();
            let call_id = &ruza::CallId::from(
                events
                    .events
                    .iter()
                    .find(|event| event.event_type == "ruza-tool-outcome-unknown")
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
            until(
                &runtime,
                &run.id,
                if stop {
                    RunStatus::Canceled
                } else {
                    RunStatus::Success
                },
            )
            .await;
            runtime.shutdown(Duration::from_secs(2)).await.unwrap();
        })
        .await
        .expect("unknown outcome and stop test timed out");
    }
}

#[tokio::test]
async fn null_input_remains_completed_across_reopen_and_scoring() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("workspace.sqlite");
        let build = || {
            let mut registry = Registry::new();
            registry
                .register_workflow(Workflow::new(
                    "null",
                    "1",
                    WorkflowNode::wait_input::<()>("ask", "Please enter input"),
                ))
                .unwrap();
            registry
        };
        let runtime = Runtime::open(&path, build()).await.unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                "null",
                thread.id,
                Target::new(TargetKind::Workflow, "null"),
                json!("input"),
            ))
            .await
            .unwrap();
        until(&runtime, &run.id, RunStatus::Suspended).await;
        let wait = runtime.waits(&run.id, true).await.unwrap().remove(0);
        runtime
            .resume(
                &wait.run_id,
                ruza::ResumeRequest::from_data(&wait.id, ())
                    .unwrap()
                    .with_node_instance_id(&wait.node_instance_id),
            )
            .await
            .unwrap();
        until(&runtime, &run.id, RunStatus::Success).await;
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
        drop(runtime);
        workspace_support::wait_for_release(&path).await;
        let runtime = Runtime::open(&path, build()).await.unwrap();
        let completed = runtime.get_run(&run.id).await.unwrap();
        assert_eq!(completed.status, RunStatus::Success);
        assert_eq!(completed.completed_output(), Some(Value::Null));
        runtime
            .resume(
                &wait.run_id,
                ruza::ResumeRequest::new(&wait.id, Value::Null)
                    .with_node_instance_id(&wait.node_instance_id),
            )
            .await
            .unwrap();
        let score = runtime
            .score_exact(&run.id, "exact", Value::Null)
            .await
            .unwrap();
        assert_eq!(score.value, 1.0);
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    })
    .await
    .expect("null wait test timed out");
}

#[tokio::test]
async fn nested_wait_binds_child_definition_version() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = Registry::new();
        registry
            .register_workflow(Workflow::new(
                "child",
                "2",
                WorkflowNode::wait_input::<String>("ask", "Please enter input"),
            ))
            .unwrap();
        registry
            .register_workflow(Workflow::new(
                "parent",
                "1",
                WorkflowNode::Workflow {
                    id: "child-node".into(),
                    workflow_id: "child".into(),
                    version: "2".into(),
                },
            ))
            .unwrap();
        let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                "nested",
                thread.id,
                Target::new(TargetKind::Workflow, "parent"),
                json!({"unrelated": true}),
            ))
            .await
            .unwrap();
        until(&runtime, &run.id, RunStatus::Suspended).await;
        let wait = runtime.waits(&run.id, true).await.unwrap().remove(0);
        assert_eq!(wait.definition_ref.kind, ruza::DefinitionKind::Workflow);
        assert_eq!(wait.definition_ref.id, "child");
        assert_eq!(wait.definition_ref.version, "2");
        runtime
            .resume(
                &wait.run_id,
                ruza::ResumeRequest::from_data(&wait.id, "answer")
                    .unwrap()
                    .with_node_instance_id(&wait.node_instance_id),
            )
            .await
            .unwrap();
        until(&runtime, &run.id, RunStatus::Success).await;
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    })
    .await
    .expect("nested wait test timed out");
}

#[test]
fn invalid_wait_conditions_are_rejected_at_registration() {
    use ruza::suspension::WaitCondition;
    for condition in [
        WaitCondition::Signal {
            name: " ".into(),
            schema: json!({"type":"string"}),
        },
        WaitCondition::Timer {
            wake_at: "invalid".into(),
        },
    ] {
        let mut registry = Registry::new();
        assert!(matches!(
            registry.register_workflow(Workflow::new(
                "unsupported",
                "1",
                WorkflowNode::Wait {
                    id: "wait".into(),
                    prompt: String::new(),
                    condition
                }
            )),
            Err(ruza::Error::Invalid(_))
        ));
    }
}

#[tokio::test]
async fn first_visible_ticket_accepts_input_immediately() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = Registry::new();
        registry
            .register_workflow(Workflow::new(
                "first",
                "1",
                WorkflowNode::wait_input::<String>("ask", "Please enter input"),
            ))
            .unwrap();
        let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                "first",
                thread.id,
                Target::new(TargetKind::Workflow, "first"),
                json!({}),
            ))
            .await
            .unwrap();
        let ticket = loop {
            if let Some(wait) = runtime.waits(&run.id, true).await.unwrap().first() {
                break wait.id.clone();
            }
            tokio::task::yield_now().await;
        };
        runtime
            .resume(
                &run.id,
                ruza::ResumeRequest::from_data(&ticket, "answer").unwrap(),
            )
            .await
            .unwrap();
        until(&runtime, &run.id, RunStatus::Success).await;
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    })
    .await
    .expect("immediate resume on first wait timed out");
}

fn mixed_registry(dir: &Path) -> Registry {
    let mut registry = Registry::new();
    let effect = dir.join("mixed-effect");
    registry
        .register_tool::<String, String, _>("effect", "1", false, move |_, input| {
            writeln!(
                fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&effect)
                    .unwrap(),
                "once"
            )
            .unwrap();
            Ok(input)
        })
        .unwrap();
    registry
        .register_tool::<String, String, _>("approval", "1", true, |_, input| Ok(input))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "mixed",
            "1",
            WorkflowNode::Parallel {
                id: "root".into(),
                branches: vec![
                    WorkflowNode::sequence(
                        "input-branch",
                        vec![
                            WorkflowNode::wait_input::<String>("ask", "Please enter input"),
                            WorkflowNode::tool("effect", "effect"),
                        ],
                    ),
                    WorkflowNode::tool("approval", "approval"),
                ],
                max_concurrency: 2,
            },
        ))
        .unwrap();
    registry
}

#[test]
#[ignore]
fn mixed_wait_harness() {
    let Ok(dir) = std::env::var("RUZA_MIXED_DIR") else {
        return;
    };
    let dir = PathBuf::from(dir);
    let action = std::env::var("RUZA_MIXED_ACTION").unwrap();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let runtime = Runtime::open(dir.join("workspace.sqlite"), mixed_registry(&dir))
            .await
            .unwrap();
        if action == "prepare" {
            let thread = runtime.create_thread(None, None).await.unwrap();
            let run = runtime
                .start(StartRun::new(
                    "mixed",
                    thread.id,
                    Target::new(TargetKind::Workflow, "mixed"),
                    json!("input"),
                ))
                .await
                .unwrap();
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                let current = runtime.get_run(&run.id).await.unwrap();
                let waits = runtime.waits(&run.id, true).await.unwrap();
                if current.status == RunStatus::Suspended
                    && let (Some(wait), Some(approval)) =
                        (waits.first(), current.pending_approvals.first())
                {
                    fs::write(
                        dir.join("mixed-ids.json"),
                        serde_json::to_vec(
                            &json!({"run":run.id,"wait":wait.id,"approval":approval.call_id}),
                        )
                        .unwrap(),
                    )
                    .unwrap();
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for parallel input and approval: {:?}",
                    current.status
                );
                tokio::task::yield_now().await;
            }
            runtime.shutdown(Duration::from_secs(2)).await.unwrap();
            return;
        }
        let ids: Value =
            serde_json::from_slice(&fs::read(dir.join("mixed-ids.json")).unwrap()).unwrap();
        let run_id = &ruza::RunId::from(ids["run"].as_str().unwrap());
        let wait_id = ids["wait"].as_str().unwrap();
        let approval_id = &ruza::CallId::from(ids["approval"].as_str().unwrap());
        if action == "resume" {
            runtime
                .resume(
                    run_id,
                    ruza::ResumeRequest::from_data(wait_id, "answer").unwrap(),
                )
                .await
                .unwrap();
            panic!("test hook did not block");
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let run = runtime.get_run(run_id).await.unwrap();
            if dir.join("mixed-effect").exists() && run.status == RunStatus::Suspended {
                assert_eq!(run.pending_approvals[0].call_id, approval_id);
                break;
            }
            assert!(
                Instant::now() < deadline,
                "input branch did not advance after restart: {:?}",
                run.status
            );
            tokio::task::yield_now().await;
        }
        runtime
            .resume(
                run_id,
                ruza::ResumeRequest::from_data(wait_id, "answer").unwrap(),
            )
            .await
            .unwrap();
        assert!(matches!(
            runtime
                .resume(
                    run_id,
                    ruza::ResumeRequest::from_data(wait_id, "different").unwrap()
                )
                .await,
            Err(ruza::Error::Conflict(_))
        ));
        runtime
            .approve_tool_call(run_id, approval_id)
            .await
            .unwrap();
        until(&runtime, run_id, RunStatus::Success).await;
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    });
}

#[cfg(feature = "test-hooks")]
#[test]
fn mixed_wait_commit_before_schedule_survives_process_crash() {
    let dir = tempfile::tempdir().unwrap();
    let spawn = |action: &str| {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--ignored", "--exact", "mixed_wait_harness", "--nocapture"])
            .env("RUZA_MIXED_DIR", dir.path())
            .env("RUZA_MIXED_ACTION", action)
            .env_remove("RUZA_TEST_COMMIT_BARRIER")
            .stdout(Stdio::null())
            .stderr(Stdio::inherit());
        if action == "resume" {
            command.env("RUZA_TEST_COMMIT_BARRIER", dir.path());
        }
        Process(command.spawn().unwrap())
    };
    let finish = |mut child: Process| {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                assert!(status.success(), "subprocess failed: {status}");
                break;
            }
            assert!(Instant::now() < deadline, "subprocess timed out");
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    finish(spawn("prepare"));
    assert!(!dir.path().join("mixed-effect").exists());
    let mut child = spawn("resume");
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if dir.path().join("commit-ready").exists() {
            child.0.kill().unwrap();
            child.0.wait().unwrap();
            break;
        }
        assert!(
            child.0.try_wait().unwrap().is_none(),
            "subprocess exited prematurely"
        );
        assert!(
            Instant::now() < deadline,
            "timed out waiting for commit sync point"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    finish(spawn("verify"));
    assert_eq!(
        fs::read_to_string(dir.path().join("mixed-effect")).unwrap(),
        "once\n"
    );
}

fn signal_registry() -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<String, String, _>("approval", "1", true, |_, input| Ok(input))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "signal",
            "1",
            WorkflowNode::sequence(
                "root",
                vec![
                    WorkflowNode::tool("approval", "approval"),
                    WorkflowNode::ruza_wait_signal::<String>("signal", "ready"),
                ],
            ),
        ))
        .unwrap();
    registry
}
#[test]
#[ignore]
fn signal_cold_harness() {
    let Ok(dir) = std::env::var("RUZA_SIGNAL_DIR") else {
        return;
    };
    let dir = PathBuf::from(dir);
    let action = std::env::var("RUZA_SIGNAL_ACTION").unwrap();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let runtime = Runtime::open(dir.join("workspace.sqlite"), signal_registry())
            .await
            .unwrap();
        if action == "prepare" {
            let thread = runtime.create_thread(None, None).await.unwrap();
            let run = runtime
                .start(StartRun::new(
                    "signal",
                    thread.id,
                    Target::new(TargetKind::Workflow, "signal"),
                    json!("input"),
                ))
                .await
                .unwrap();
            let waiting = until(&runtime, &run.id, RunStatus::Suspended).await;
            let bad = runtime
                .ruza_signal(&run.id, "bad", "ready", json!(42))
                .await
                .unwrap();
            assert_eq!(bad.status, ruza::harness::signal::SignalStatus::Pending);
            let good = runtime
                .ruza_signal(&run.id, "good", "ready", json!("answer"))
                .await
                .unwrap();
            assert_eq!(
                runtime
                    .ruza_signal(&run.id, "good", "ready", json!("answer"))
                    .await
                    .unwrap(),
                good
            );
            assert!(matches!(
                runtime
                    .ruza_signal(&run.id, "good", "ready", json!("different"))
                    .await,
                Err(ruza::Error::Conflict(_))
            ));
            fs::write(
                dir.join("signal-ids.json"),
                serde_json::to_vec(
                    &json!({"run":run.id,"approval":waiting.pending_approvals[0].call_id}),
                )
                .unwrap(),
            )
            .unwrap();
            runtime.shutdown(Duration::from_secs(2)).await.unwrap();
            return;
        }
        let ids: Value =
            serde_json::from_slice(&fs::read(dir.join("signal-ids.json")).unwrap()).unwrap();
        let run = &ruza::RunId::from(ids["run"].as_str().unwrap());
        let approval = &ruza::CallId::from(ids["approval"].as_str().unwrap());
        runtime.approve_tool_call(run, approval).await.unwrap();
        assert_eq!(
            until(&runtime, run, RunStatus::Success)
                .await
                .completed_output(),
            Some(json!("answer"))
        );
        let bad = runtime
            .ruza_signal(run, "bad", "ready", json!(42))
            .await
            .unwrap();
        assert_eq!(bad.status, ruza::harness::signal::SignalStatus::Rejected);
        let good = runtime
            .ruza_signal(run, "good", "ready", json!("answer"))
            .await
            .unwrap();
        assert_eq!(good.status, ruza::harness::signal::SignalStatus::Consumed);
        let events = runtime.events(run, 0, 100).await.unwrap();
        assert_eq!(
            events
                .events
                .iter()
                .filter(|e| e.event_type == "ruza-signal-rejected")
                .count(),
            1
        );
        assert_eq!(
            events
                .events
                .iter()
                .filter(|e| e.event_type == "ruza-wait-resumed")
                .count(),
            1
        );
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    });
}
#[test]
fn early_signal_survives_cold_process_and_preserves_fifo() {
    let dir = tempfile::tempdir().unwrap();
    for action in ["prepare", "verify"] {
        let mut child = Process(
            Command::new(std::env::current_exe().unwrap())
                .args(["--ignored", "--exact", "signal_cold_harness", "--nocapture"])
                .env("RUZA_SIGNAL_DIR", dir.path())
                .env("RUZA_SIGNAL_ACTION", action)
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .spawn()
                .unwrap(),
        );
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                assert!(status.success(), "subprocess failed: {status}");
                break;
            }
            assert!(Instant::now() < deadline, "subprocess timed out");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

#[tokio::test]
async fn invalid_signal_for_existing_wait_does_not_consume_identifier() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = Registry::new();
        registry
            .register_workflow(Workflow::new(
                "signal",
                "1",
                WorkflowNode::ruza_wait_signal::<String>("wait", "ready"),
            ))
            .unwrap();
        let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                "wait",
                thread.id,
                Target::new(TargetKind::Workflow, "signal"),
                json!(null),
            ))
            .await
            .unwrap();
        until(&runtime, &run.id, RunStatus::Suspended).await;
        assert!(matches!(
            runtime
                .ruza_signal(&run.id, "one", "ready", json!(42))
                .await,
            Err(ruza::Error::Invalid(_))
        ));
        assert_eq!(runtime.waits(&run.id, true).await.unwrap().len(), 1);
        let signal = runtime
            .ruza_signal(&run.id, "one", "ready", json!("fixed"))
            .await
            .unwrap();
        assert_eq!(signal.status, ruza::harness::signal::SignalStatus::Consumed);
        assert_eq!(
            until(&runtime, &run.id, RunStatus::Success)
                .await
                .completed_output(),
            Some(json!("fixed"))
        );
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    })
    .await
    .expect("signal validation timed out");
}

#[test]
#[ignore]
fn timer_cold_harness() {
    let Ok(dir) = std::env::var("RUZA_TIMER_DIR") else {
        return;
    };
    let dir = PathBuf::from(dir);
    let action = std::env::var("RUZA_TIMER_ACTION").unwrap();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let wake_at = if action == "prepare" {
            let wake = chrono::Utc::now() + chrono::Duration::seconds(2);
            let value = wake.to_rfc3339();
            fs::write(dir.join("wake"), &value).unwrap();
            value
        } else {
            fs::read_to_string(dir.join("wake")).unwrap()
        };
        let mut registry = Registry::new();
        registry
            .register_workflow(Workflow::new(
                "timer",
                "1",
                WorkflowNode::sleep_until("wait", wake_at),
            ))
            .unwrap();
        let runtime = Runtime::open(dir.join("workspace.sqlite"), registry)
            .await
            .unwrap();
        if action == "prepare" {
            let thread = runtime.create_thread(None, None).await.unwrap();
            let run = runtime
                .start(StartRun::new(
                    "timer",
                    thread.id,
                    Target::new(TargetKind::Workflow, "timer"),
                    json!("input"),
                ))
                .await
                .unwrap();
            until(&runtime, &run.id, RunStatus::Waiting).await;
            fs::write(dir.join("timer-run"), run.id.as_str()).unwrap();
            runtime.shutdown(Duration::from_secs(2)).await.unwrap();
            return;
        }
        let run_id = ruza::RunId::from(fs::read_to_string(dir.join("timer-run")).unwrap());
        until(&runtime, &run_id, RunStatus::Success).await;
        let waits = runtime.waits(&run_id, false).await.unwrap();
        assert_eq!(waits.len(), 1);
        assert_eq!(waits[0].status, ruza::suspension::WaitStatus::Resumed);
        assert!(matches!(
            runtime
                .resume(
                    &waits[0].run_id,
                    ruza::ResumeRequest::new(&waits[0].id, Value::Null)
                        .with_node_instance_id(&waits[0].node_instance_id)
                )
                .await,
            Err(ruza::Error::Conflict(_))
        ));
        let events = runtime.events(&run_id, 0, 100).await.unwrap();
        assert_eq!(
            events
                .events
                .iter()
                .filter(|event| event.event_type == "ruza-wait-resumed")
                .count(),
            1
        );
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    });
}
#[test]
fn timer_due_across_process_restart_fires_once() {
    let dir = tempfile::tempdir().unwrap();
    for action in ["prepare", "verify", "verify"] {
        let mut child = Process(
            Command::new(std::env::current_exe().unwrap())
                .args(["--ignored", "--exact", "timer_cold_harness", "--nocapture"])
                .env("RUZA_TIMER_DIR", dir.path())
                .env("RUZA_TIMER_ACTION", action)
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .spawn()
                .unwrap(),
        );
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                assert!(status.success(), "subprocess failed: {status}");
                break;
            }
            assert!(Instant::now() < deadline, "subprocess timed out");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

#[tokio::test]
async fn signal_on_unknown_is_ready_but_does_not_dispatch() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let dir = tempfile::tempdir().unwrap();
        let release = std::sync::Arc::new(tokio::sync::Notify::new());
        let entered = std::sync::Arc::new(tokio::sync::Notify::new());
        let mut registry = Registry::new();
        let started = entered.clone();
        let signal = release.clone();
        registry
            .register_async_tool::<String, String, _, _>(
                "uncertain",
                "1",
                false,
                move |_, _input| {
                    let started = started.clone();
                    let signal = signal.clone();
                    async move {
                        started.notify_one();
                        signal.notified().await;
                        Err(ruza::Error::Internal("outcome unknown".into()))
                    }
                },
            )
            .unwrap();
        let effect = dir.path().join("signal-effect");
        registry
            .register_tool::<String, String, _>("effect", "1", false, move |_, input| {
                fs::write(&effect, "once").unwrap();
                Ok(input)
            })
            .unwrap();
        registry
            .register_workflow(Workflow::new(
                "mixed-signal",
                "1",
                WorkflowNode::Parallel {
                    id: "root".into(),
                    branches: vec![
                        WorkflowNode::tool("uncertain", "uncertain"),
                        WorkflowNode::sequence(
                            "signal-branch",
                            vec![
                                WorkflowNode::ruza_wait_signal::<String>("wait", "ready"),
                                WorkflowNode::tool("effect", "effect"),
                            ],
                        ),
                    ],
                    max_concurrency: 2,
                },
            ))
            .unwrap();
        let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                "unknown-signal",
                thread.id,
                Target::new(TargetKind::Workflow, "mixed-signal"),
                json!("input"),
            ))
            .await
            .unwrap();
        entered.notified().await;
        loop {
            if !runtime.waits(&run.id, true).await.unwrap().is_empty() {
                break;
            }
            tokio::task::yield_now().await;
        }
        release.notify_one();
        until(&runtime, &run.id, RunStatus::OutcomeUnknown).await;
        let record = runtime
            .ruza_signal(&run.id, "one", "ready", json!("answer"))
            .await
            .unwrap();
        assert_eq!(record.status, ruza::harness::signal::SignalStatus::Consumed);
        assert_eq!(
            runtime.get_run(&run.id).await.unwrap().status,
            RunStatus::OutcomeUnknown
        );
        assert!(!dir.path().join("signal-effect").exists());
        let events = runtime.events(&run.id, 0, 100).await.unwrap();
        let call = &ruza::CallId::from(
            events
                .events
                .iter()
                .find(|event| event.event_type == "ruza-tool-outcome-unknown")
                .unwrap()
                .payload["tool_call_id"]
                .as_str()
                .unwrap(),
        );
        runtime
            .resolve(
                &run.id,
                call,
                ruza::Resolution::Completed {
                    output: json!("confirmed"),
                },
            )
            .await
            .unwrap();
        until(&runtime, &run.id, RunStatus::Success).await;
        assert_eq!(
            fs::read_to_string(dir.path().join("signal-effect")).unwrap(),
            "once"
        );
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    })
    .await
    .expect("unknown status signal test timed out");
}

fn event_types(events: &ruza::EventPage, kind: &str) -> usize {
    events
        .events
        .iter()
        .filter(|event| event.event_type == kind)
        .count()
}

#[tokio::test]
async fn parallel_same_name_waits_consume_signals_in_request_order() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let dir = tempfile::tempdir().unwrap();
        let mut registry = Registry::new();
        registry
            .register_workflow(Workflow::new(
                "pair",
                "1",
                WorkflowNode::Parallel {
                    id: "root".into(),
                    branches: vec![
                        WorkflowNode::ruza_wait_signal::<String>("first", "ready"),
                        WorkflowNode::ruza_wait_signal::<String>("second", "ready"),
                    ],
                    max_concurrency: 2,
                },
            ))
            .unwrap();
        let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                "pair",
                thread.id,
                Target::new(TargetKind::Workflow, "pair"),
                json!(null),
            ))
            .await
            .unwrap();
        let requested = loop {
            let waits = runtime.waits(&run.id, true).await.unwrap();
            if waits.len() == 2 {
                break waits;
            }
            tokio::task::yield_now().await;
        };
        runtime
            .ruza_signal(&run.id, "a", "ready", json!("a"))
            .await
            .unwrap();
        runtime
            .ruza_signal(&run.id, "b", "ready", json!("b"))
            .await
            .unwrap();
        until(&runtime, &run.id, RunStatus::Success).await;
        let all = runtime.waits(&run.id, false).await.unwrap();
        let payload_of = |id: &str| {
            all.iter()
                .find(|wait| wait.id == id)
                .unwrap()
                .payload
                .clone()
        };
        // The ticket whose `wait.requested` was persisted first gets the first admitted signal.
        assert_eq!(payload_of(&requested[0].id), Some(json!("a")));
        assert_eq!(payload_of(&requested[1].id), Some(json!("b")));
        let signals = runtime.ruza_signals(&run.id).await.unwrap();
        assert_eq!(
            signals[0].wait_id.as_deref(),
            Some(requested[0].id.as_str())
        );
        assert_eq!(
            signals[1].wait_id.as_deref(),
            Some(requested[1].id.as_str())
        );
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    })
    .await
    .expect("parallel same-name wait test timed out");
}

#[tokio::test]
async fn signal_events_hide_payload_and_ack_distinguishes_replay() {
    tokio::time::timeout(Duration::from_secs(10), async {
        use ruza::harness::signal::{SignalRequest, SignalStatus};
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("workspace.sqlite"), signal_registry())
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                "leak",
                thread.id,
                Target::new(TargetKind::Workflow, "signal"),
                json!("input"),
            ))
            .await
            .unwrap();
        let waiting = until(&runtime, &run.id, RunStatus::Suspended).await;
        let request = |id: &str, payload: Value| SignalRequest {
            signal_id: id.into(),
            name: "ready".into(),
            payload,
        };
        let bad = runtime
            .ruza_submit_signal(&run.id, request("bad", json!({"secret":"SECRET-BAD"})))
            .await
            .unwrap();
        assert!(bad.created);
        let good = runtime
            .ruza_submit_signal(&run.id, request("good", json!("SECRET-GOOD")))
            .await
            .unwrap();
        assert!(good.created && good.record.status == SignalStatus::Pending);
        let replay = runtime
            .ruza_submit_signal(&run.id, request("good", json!("SECRET-GOOD")))
            .await
            .unwrap();
        assert!(!replay.created);
        assert_eq!(replay.record, good.record);
        assert!(matches!(
            runtime
                .ruza_submit_signal(&run.id, request("large", json!("x".repeat(16 * 1024))))
                .await,
            Err(ruza::Error::Invalid(_))
        ));
        runtime
            .approve_tool_call(&waiting.id, &waiting.pending_approvals[0].call_id)
            .await
            .unwrap();
        assert_eq!(
            until(&runtime, &run.id, RunStatus::Success)
                .await
                .completed_output(),
            Some(json!("SECRET-GOOD"))
        );
        let signals = runtime.ruza_signals(&run.id).await.unwrap();
        assert_eq!(
            signals
                .iter()
                .map(|s| (s.signal_id.as_str(), s.status.clone()))
                .collect::<Vec<_>>(),
            vec![
                ("bad", SignalStatus::Rejected),
                ("good", SignalStatus::Consumed)
            ]
        );
        assert_eq!(
            signals[0].error.as_ref().unwrap().code,
            ruza::ErrorCode::InvalidPayload
        );
        let events = runtime.events(&run.id, 0, 200).await.unwrap();
        assert_eq!(event_types(&events, "ruza-signal-accepted"), 2);
        assert_eq!(event_types(&events, "ruza-signal-rejected"), 1);
        assert_eq!(event_types(&events, "ruza-signal-consumed"), 1);
        for event in &events.events {
            if event.event_type.starts_with("signal.") || event.event_type.starts_with("wait.") {
                let text = event.payload.to_string();
                assert!(
                    !text.contains("SECRET"),
                    "event leaked signal payload: {text}"
                );
            }
        }
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    })
    .await
    .expect("signal event test timed out");
}

#[tokio::test]
async fn stop_cancels_pending_signals_and_rejects_new_ones() {
    tokio::time::timeout(Duration::from_secs(10), async {
        use ruza::harness::signal::SignalStatus;
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("workspace.sqlite"), signal_registry())
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                "stop",
                thread.id,
                Target::new(TargetKind::Workflow, "signal"),
                json!("input"),
            ))
            .await
            .unwrap();
        until(&runtime, &run.id, RunStatus::Suspended).await;
        runtime
            .ruza_signal(&run.id, "early", "ready", json!("early"))
            .await
            .unwrap();
        runtime.cancel(&run.id).await.unwrap();
        until(&runtime, &run.id, RunStatus::Canceled).await;
        let signals = runtime.ruza_signals(&run.id).await.unwrap();
        assert_eq!(signals[0].status, SignalStatus::Cancelled);
        assert!(signals[0].wait_id.is_none());
        // Replaying an admitted original only reads the existing result; new signals are rejected.
        assert_eq!(
            runtime
                .ruza_signal(&run.id, "early", "ready", json!("early"))
                .await
                .unwrap()
                .status,
            SignalStatus::Cancelled
        );
        assert!(matches!(
            runtime
                .ruza_signal(&run.id, "late", "ready", json!("late"))
                .await,
            Err(ruza::Error::Conflict(_))
        ));
        let events = runtime.events(&run.id, 0, 200).await.unwrap();
        assert_eq!(event_types(&events, "ruza-signal-canceled"), 1);
        assert_eq!(event_types(&events, "ruza-signal-consumed"), 0);
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    })
    .await
    .expect("stop signal test timed out");
}

fn signal_effect_registry(dir: &Path) -> Registry {
    let mut registry = Registry::new();
    let effect = dir.join("signal-effect");
    registry
        .register_tool::<String, String, _>("effect", "1", false, move |_, input| {
            writeln!(
                fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&effect)
                    .unwrap(),
                "once"
            )
            .unwrap();
            Ok(input)
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "signal-effect",
            "1",
            WorkflowNode::sequence(
                "root",
                vec![
                    WorkflowNode::ruza_wait_signal::<String>("wait", "ready"),
                    WorkflowNode::tool("effect", "effect"),
                ],
            ),
        ))
        .unwrap();
    registry
}

#[test]
#[ignore]
fn signal_commit_harness() {
    let Ok(dir) = std::env::var("RUZA_SIGNAL_COMMIT_DIR") else {
        return;
    };
    let dir = PathBuf::from(dir);
    let action = std::env::var("RUZA_SIGNAL_COMMIT_ACTION").unwrap();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let runtime = Runtime::open(dir.join("workspace.sqlite"), signal_effect_registry(&dir))
            .await
            .unwrap();
        if action == "prepare" {
            let thread = runtime.create_thread(None, None).await.unwrap();
            let run = runtime
                .start(StartRun::new(
                    "commit",
                    thread.id,
                    Target::new(TargetKind::Workflow, "signal-effect"),
                    json!(null),
                ))
                .await
                .unwrap();
            until(&runtime, &run.id, RunStatus::Suspended).await;
            fs::write(dir.join("signal-run"), run.id.as_str()).unwrap();
            runtime.shutdown(Duration::from_secs(2)).await.unwrap();
            return;
        }
        let run_id = ruza::RunId::from(fs::read_to_string(dir.join("signal-run")).unwrap());
        if action == "signal" {
            runtime
                .ruza_signal(&run_id, "one", "ready", json!("answer"))
                .await
                .unwrap();
            panic!("test hook did not block");
        }
        let run = until(&runtime, &run_id, RunStatus::Success).await;
        assert_eq!(run.completed_output(), Some(json!("answer")));
        let replay = runtime
            .ruza_submit_signal(
                &run_id,
                ruza::harness::signal::SignalRequest {
                    signal_id: "one".into(),
                    name: "ready".into(),
                    payload: json!("answer"),
                },
            )
            .await
            .unwrap();
        assert!(!replay.created);
        assert_eq!(
            replay.record.status,
            ruza::harness::signal::SignalStatus::Consumed
        );
        let events = runtime.events(&run_id, 0, 200).await.unwrap();
        assert_eq!(event_types(&events, "ruza-signal-consumed"), 1);
        assert_eq!(event_types(&events, "ruza-wait-resumed"), 1);
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    });
}

#[cfg(feature = "test-hooks")]
#[test]
fn signal_commit_before_wake_survives_process_kill() {
    let dir = tempfile::tempdir().unwrap();
    let spawn = |action: &str| {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--ignored",
                "--exact",
                "signal_commit_harness",
                "--nocapture",
            ])
            .env("RUZA_SIGNAL_COMMIT_DIR", dir.path())
            .env("RUZA_SIGNAL_COMMIT_ACTION", action)
            .env_remove("RUZA_TEST_COMMIT_BARRIER")
            .stdout(Stdio::null())
            .stderr(Stdio::inherit());
        if action == "signal" {
            command.env("RUZA_TEST_COMMIT_BARRIER", dir.path());
        }
        Process(command.spawn().unwrap())
    };
    let finish = |mut child: Process| {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                assert!(status.success(), "subprocess failed: {status}");
                break;
            }
            assert!(Instant::now() < deadline, "subprocess timed out");
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    finish(spawn("prepare"));
    let mut child = spawn("signal");
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if dir.path().join("commit-ready").exists() {
            child.0.kill().unwrap();
            child.0.wait().unwrap();
            break;
        }
        assert!(
            child.0.try_wait().unwrap().is_none(),
            "subprocess exited prematurely"
        );
        assert!(
            Instant::now() < deadline,
            "timed out waiting for commit sync point"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    // Consumption committed but not yet woken: the side effect has not happened, so the new process executes it exactly once after recovery.
    assert!(!dir.path().join("signal-effect").exists());
    finish(spawn("verify"));
    finish(spawn("verify"));
    assert_eq!(
        fs::read_to_string(dir.path().join("signal-effect")).unwrap(),
        "once\n"
    );
}

#[tokio::test]
async fn early_signal_drain_continues_past_fully_rejected_batch() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("workspace.sqlite"), signal_registry())
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                "drain",
                thread.id,
                Target::new(TargetKind::Workflow, "signal"),
                json!("input"),
            ))
            .await
            .unwrap();
        let waiting = until(&runtime, &run.id, RunStatus::Suspended).await;
        // An invalid prefix longer than one 64-item batch, with the valid signal in the second batch.
        for index in 0..70 {
            runtime
                .ruza_signal(&run.id, &format!("bad-{index}"), "ready", json!(index))
                .await
                .unwrap();
        }
        runtime
            .ruza_signal(&run.id, "good", "ready", json!("ok"))
            .await
            .unwrap();
        runtime
            .approve_tool_call(&waiting.id, &waiting.pending_approvals[0].call_id)
            .await
            .unwrap();
        assert_eq!(
            until(&runtime, &run.id, RunStatus::Success)
                .await
                .completed_output(),
            Some(json!("ok"))
        );
        let signals = runtime.ruza_signals(&run.id).await.unwrap();
        assert_eq!(
            signals
                .iter()
                .filter(|s| s.status == ruza::harness::signal::SignalStatus::Rejected)
                .count(),
            70
        );
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    })
    .await
    .expect("batched drain test timed out");
}
