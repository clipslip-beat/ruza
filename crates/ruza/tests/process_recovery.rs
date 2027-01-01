use ruza::ScriptedTurn;
use ruza::{
    AgentDefinition, AgentModel, Registry, Resolution, RunStatus, Runtime, StartRun, Target,
    TargetKind, Workflow, WorkflowNode,
};
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

fn registry(dir: &Path, mode: &str) -> Registry {
    let mut registry = Registry::new();
    let dir = dir.to_path_buf();
    let mode = mode.to_owned();
    registry
        .register_async_tool::<String, String, _, _>("tool", "1", true, move |_, input| {
            let dir = dir.clone();
            let mode = mode.clone();
            async move {
                if mode == "before" {
                    fs::write(dir.join("barrier"), "started").unwrap();
                    std::future::pending::<()>().await;
                }
                writeln!(
                    fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(dir.join("effect"))
                        .unwrap(),
                    "once"
                )
                .unwrap();
                if mode == "after" {
                    fs::write(dir.join("barrier"), "effect").unwrap();
                    std::future::pending::<()>().await;
                }
                Ok(input)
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
                steps: vec![WorkflowNode::tool("step", "tool")],
            },
        })
        .unwrap();
    registry
}

fn agent_registry(dir: &Path, mode: &str) -> Registry {
    let mut registry = Registry::new();
    for (id, approval) in [("first", false), ("second", true)] {
        let path = dir.join(id);
        let barrier = dir.join("barrier");
        let pause_after = id == "second" && mode == "agent_after";
        registry
            .register_async_tool::<Value, Value, _, _>(id, "1", approval, move |_, input| {
                let path = path.clone();
                let barrier = barrier.clone();
                async move {
                    writeln!(
                        fs::OpenOptions::new()
                            .create(true)
                            .append(true)
                            .open(path)
                            .unwrap(),
                        "once"
                    )
                    .unwrap();
                    if pause_after {
                        fs::write(barrier, "effect").unwrap();
                        std::future::pending::<()>().await;
                    }
                    Ok(input)
                }
            })
            .unwrap();
    }
    let call = |id: &str, name: &str| {
        ScriptedTurn::tool_call(id, name.to_owned(), json!({"value": "input"}))
    };
    let turn = |content: Vec<ScriptedTurn>| content.into_iter().collect::<ScriptedTurn>();
    registry
        .register_agent(AgentDefinition {
            id: "agent".into(),
            version: "1".into(),
            model: AgentModel::Scripted {
                turns: vec![
                    turn(vec![call("first-id", "first"), call("second-id", "second")]),
                    turn(vec![ScriptedTurn::text("done")]),
                ],
            },
            instructions: "test".into(),
            tools: vec!["first".into(), "second".into()],
            delegates: Vec::new(),
            delegate_descriptions: Default::default(),
            max_steps: 3,
            model_settings: ruza::ModelSettings {
                max_output_tokens: 1024,
                timeout: ruza::ModelTimeoutSettings { step_ms: 120_000 },
                temperature: None,
                top_p: None,
                ..Default::default()
            },
            structured_output: None,
            ruza_max_output_retries: 0,
            max_processor_retries: 0,
            input_processors: vec![],
            output_processors: vec![],
            max_concurrent_tools: 8,
            tool_result_processors: vec![],
            llm_response_processors: vec![],
            context_budget: None,
            response_cache: None,
            fallback_models: Vec::new(),
            tool_search: None,
        })
        .unwrap();
    registry
}

async fn until(runtime: &Runtime, id: &ruza::RunId, expected: RunStatus) -> ruza::Run {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let run = runtime.get_run(id).await.unwrap();
        if run.status == expected {
            return run;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for status: {:?}",
            run.status
        );
        tokio::task::yield_now().await;
    }
}

#[test]
#[ignore]
fn process_harness() {
    let Ok(dir) = std::env::var("RUZA_RECOVERY_DIR") else {
        return;
    };
    let dir = PathBuf::from(dir);
    let action = std::env::var("RUZA_RECOVERY_ACTION").unwrap();
    let mode = std::env::var("RUZA_RECOVERY_MODE").unwrap();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let runtime = Runtime::open(
            dir.join("workspace.sqlite"),
            if mode.starts_with("agent") {
                agent_registry(&dir, &mode)
            } else {
                registry(&dir, &mode)
            },
        )
        .await
        .unwrap();
        if action == "prepare" || action == "prepare_agent" {
            let thread = runtime.create_thread(None, None).await.unwrap();
            let request = StartRun::new(
                "request",
                thread.id.clone(),
                Target::new(
                    if mode.starts_with("agent") {
                        TargetKind::Agent
                    } else {
                        TargetKind::Workflow
                    },
                    if mode.starts_with("agent") {
                        "agent"
                    } else {
                        "flow"
                    },
                ),
                json!("input"),
            );
            let run = runtime.start(request.clone()).await.unwrap();
            let waiting = until(&runtime, &run.id, RunStatus::Suspended).await;
            assert!(!dir.join("effect").exists());
            if mode == "agent" {
                assert_eq!(fs::read_to_string(dir.join("first")).unwrap(), "once\n");
                assert!(!dir.join("second").exists());
            }
            assert_eq!(runtime.start(request.clone()).await.unwrap().id, run.id);
            let mut changed = request.clone();
            changed.input = json!("different");
            assert!(matches!(
                runtime.start(changed).await,
                Err(ruza::Error::Conflict(_))
            ));
            let mut other = request.clone();
            other.request_id = "other".into();
            assert!(matches!(
                runtime.start(other.clone()).await,
                Err(ruza::Error::ThreadBusy)
            ));
            if mode != "agent" {
                let other_thread = runtime.create_thread(None, None).await.unwrap();
                other.thread_id = other_thread.id;
                let other_run = runtime.start(other).await.unwrap();
                assert_ne!(other_run.id, run.id);
                until(&runtime, &other_run.id, RunStatus::Suspended).await;
            }
            fs::write(
                dir.join("ids.json"),
                serde_json::to_vec(
                    &json!({"run": run.id, "approval": waiting.pending_approvals[0].call_id, "request": request}),
                )
                .unwrap(),
            )
            .unwrap();
            return;
        }
        let ids: Value = serde_json::from_slice(&fs::read(dir.join("ids.json")).unwrap()).unwrap();
        let run_id = &ruza::RunId::from(ids["run"].as_str().unwrap());
        let approval_id = &ruza::CallId::from(ids["approval"].as_str().unwrap());
        match action.as_str() {
            "approve" | "approve_agent" => {
                runtime
                    .approve_tool_call(run_id, approval_id)
                    .await
                    .unwrap();
                runtime
                    .approve_tool_call(run_id, approval_id)
                    .await
                    .unwrap();
                if mode == "normal" || mode == "agent" {
                    until(&runtime, run_id, RunStatus::Success).await;
                } else {
                    std::future::pending::<()>().await;
                }
            }
            "unknown" => {
                let run = until(&runtime, run_id, RunStatus::OutcomeUnknown).await;
                let events = runtime.events(run_id, 0, 100).await.unwrap();
                let event = events
                    .events
                    .iter()
                    .find(|event| event.event_type == "ruza-tool-outcome-unknown")
                    .unwrap();
                let call = &ruza::CallId::from(event.payload["tool_call_id"].as_str().unwrap());
                runtime
                    .resolve(
                        run_id,
                        call,
                        Resolution::Completed {
                            output: json!("resolved"),
                        },
                    )
                    .await
                    .unwrap();
                let completed = until(&runtime, run_id, RunStatus::Success).await;
                assert_eq!(
                    completed.output,
                    Some(if mode.starts_with("agent") {
                        json!("done")
                    } else {
                        json!("resolved")
                    })
                );
                assert!(run.last_seq < completed.last_seq);
            }
            "verify" | "verify_agent" => {
                let run = until(&runtime, run_id, RunStatus::Success).await;
                let request: StartRun = serde_json::from_value(ids["request"].clone()).unwrap();
                assert_eq!(runtime.start(request.clone()).await.unwrap().id, run_id);
                let mut changed = request;
                changed.input = json!("different");
                assert!(matches!(
                    runtime.start(changed).await,
                    Err(ruza::Error::Conflict(_))
                ));
                let page = runtime.events(run_id, 0, 100).await.unwrap();
                assert_eq!(page.next_seq, run.last_seq);
                assert!(
                    page.events
                        .windows(2)
                        .all(|pair| pair[1].seq == pair[0].seq + 1)
                );
                assert!(
                    page.events
                        .iter()
                        .any(|event| event.event_type == "tool-result")
                );
                runtime
                    .approve_tool_call(run_id, approval_id)
                    .await
                    .unwrap();
            }
            _ => panic!("unknown operation"),
        }
    });
}

struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn spawn(dir: &Path, action: &str, mode: &str) -> Process {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--ignored", "--exact", "process_harness", "--nocapture"])
        .env("RUZA_RECOVERY_DIR", dir)
        .env("RUZA_RECOVERY_ACTION", action)
        .env("RUZA_RECOVERY_MODE", mode)
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    command.env_remove("RUZA_TEST_COMMIT_BARRIER");
    if mode == "commit" {
        command.env("RUZA_TEST_COMMIT_BARRIER", dir);
    }
    Process(command.spawn().unwrap())
}

fn finish(mut child: Process) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            assert!(status.success(), "subprocess failed: {status}");
            return;
        }
        assert!(Instant::now() < deadline, "subprocess timed out");
        std::thread::sleep(Duration::from_millis(10));
    }
}
fn crash_at_barrier(mut child: Process, dir: &Path, marker: &str) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if dir.join(marker).exists() {
            child.0.kill().unwrap();
            child.0.wait().unwrap();
            return;
        }
        assert!(
            child.0.try_wait().unwrap().is_none(),
            "subprocess exited before sync point"
        );
        assert!(
            Instant::now() < deadline,
            "timed out waiting for sync point"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn cold_process_approval_and_recovery() {
    for mode in ["before", "after", "normal"] {
        let dir = tempfile::tempdir().unwrap();
        finish(spawn(dir.path(), "prepare", mode));
        assert!(!dir.path().join("effect").exists());
        let child = spawn(dir.path(), "approve", mode);
        if mode == "normal" || mode == "agent" {
            finish(child);
        } else {
            crash_at_barrier(child, dir.path(), "barrier");
            finish(spawn(dir.path(), "unknown", "normal"));
        }
        assert_eq!(dir.path().join("effect").exists(), mode != "before");
        finish(spawn(dir.path(), "verify", "normal"));
        assert_eq!(dir.path().join("effect").exists(), mode != "before");
        if mode != "before" {
            assert_eq!(
                fs::read_to_string(dir.path().join("effect")).unwrap(),
                "once\n"
            );
        }
    }
}

#[test]
fn agent_multi_tool_approval_cold_recovery() {
    let dir = tempfile::tempdir().unwrap();
    finish(spawn(dir.path(), "prepare_agent", "agent"));
    assert_eq!(
        fs::read_to_string(dir.path().join("first")).unwrap(),
        "once\n"
    );
    assert!(!dir.path().join("second").exists());
    finish(spawn(dir.path(), "approve_agent", "agent"));
    finish(spawn(dir.path(), "verify_agent", "agent"));
    for id in ["first", "second"] {
        assert_eq!(fs::read_to_string(dir.path().join(id)).unwrap(), "once\n");
    }
}

#[cfg(feature = "test-hooks")]
#[test]
fn committed_result_survives_crash_before_notification() {
    let dir = tempfile::tempdir().unwrap();
    finish(spawn(dir.path(), "prepare", "normal"));
    let child = spawn(dir.path(), "approve", "commit");
    crash_at_barrier(child, dir.path(), "commit-ready");
    assert_eq!(
        fs::read_to_string(dir.path().join("effect")).unwrap(),
        "once\n"
    );
    finish(spawn(dir.path(), "verify", "normal"));
    assert_eq!(
        fs::read_to_string(dir.path().join("effect")).unwrap(),
        "once\n"
    );
}

#[test]
fn agent_unknown_resolution_does_not_repeat_effect() {
    let dir = tempfile::tempdir().unwrap();
    finish(spawn(dir.path(), "prepare_agent", "agent"));
    crash_at_barrier(
        spawn(dir.path(), "approve_agent", "agent_after"),
        dir.path(),
        "barrier",
    );
    finish(spawn(dir.path(), "unknown", "agent"));
    finish(spawn(dir.path(), "verify_agent", "agent"));
    for id in ["first", "second"] {
        assert_eq!(fs::read_to_string(dir.path().join(id)).unwrap(), "once\n");
    }
}

fn parallel_registry(dir: &Path, mode: &str) -> Registry {
    let mut registry = Registry::new();
    let first = dir.join("parallel-first");
    registry
        .register_tool::<String, String, _>("parallel_first", "1", false, move |_, input| {
            writeln!(
                fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&first)
                    .unwrap(),
                "once"
            )
            .unwrap();
            Ok(input)
        })
        .unwrap();
    let dir = dir.to_path_buf();
    let mode = mode.to_owned();
    registry
        .register_async_tool::<String, String, _, _>(
            "parallel_second",
            "1",
            true,
            move |_, input| {
                let dir = dir.clone();
                let mode = mode.clone();
                async move {
                    if mode == "before" {
                        fs::write(dir.join("barrier"), "started").unwrap();
                        std::future::pending::<()>().await;
                    }
                    writeln!(
                        fs::OpenOptions::new()
                            .create(true)
                            .append(true)
                            .open(dir.join("parallel-second"))
                            .unwrap(),
                        "once"
                    )
                    .unwrap();
                    if mode == "after" {
                        fs::write(dir.join("barrier"), "effect").unwrap();
                        std::future::pending::<()>().await;
                    }
                    Ok(input)
                }
            },
        )
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "parallel",
            "1",
            WorkflowNode::Parallel {
                id: "root".into(),
                branches: vec![
                    WorkflowNode::tool("first", "parallel_first"),
                    WorkflowNode::tool("second", "parallel_second"),
                ],
                max_concurrency: 2,
            },
        ))
        .unwrap();
    registry
}

#[test]
#[ignore]
fn parallel_harness() {
    let Ok(dir) = std::env::var("RUZA_PARALLEL_DIR") else {
        return;
    };
    let dir = PathBuf::from(dir);
    let action = std::env::var("RUZA_PARALLEL_ACTION").unwrap();
    let mode = std::env::var("RUZA_PARALLEL_MODE").unwrap();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let runtime = Runtime::open(dir.join("workspace.sqlite"), parallel_registry(&dir, &mode))
            .await
            .unwrap();
        if action == "prepare" {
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
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                let run = runtime.get_run(&run.id).await.unwrap();
                let events = runtime.events(&run.id, 0, 100).await.unwrap();
                if let Some(approval) = run.pending_approvals.first()
                    && events
                        .events
                        .iter()
                        .any(|event| event.event_type == "tool-result")
                {
                    fs::write(
                        dir.join("parallel-ids.json"),
                        serde_json::to_vec(&json!({"run":run.id,"approval":approval.call_id}))
                            .unwrap(),
                    )
                    .unwrap();
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for first parallel branch commit"
                );
                tokio::task::yield_now().await;
            }
            runtime.shutdown(Duration::from_secs(2)).await.unwrap();
            return;
        }
        let ids: Value =
            serde_json::from_slice(&fs::read(dir.join("parallel-ids.json")).unwrap()).unwrap();
        let run_id = &ruza::RunId::from(ids["run"].as_str().unwrap());
        let approval_id = &ruza::CallId::from(ids["approval"].as_str().unwrap());
        match action.as_str() {
            "approve" => {
                runtime
                    .approve_tool_call(run_id, approval_id)
                    .await
                    .unwrap();
                std::future::pending::<()>().await;
            }
            "resolve" => {
                until(&runtime, run_id, RunStatus::OutcomeUnknown).await;
                let events = runtime.events(run_id, 0, 100).await.unwrap();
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
                        run_id,
                        call,
                        Resolution::Completed {
                            output: json!("resolved"),
                        },
                    )
                    .await
                    .unwrap();
                until(&runtime, run_id, RunStatus::Success).await;
            }
            "verify" => {
                let run = until(&runtime, run_id, RunStatus::Success).await;
                let page = runtime.events(run_id, 0, 100).await.unwrap();
                assert_eq!(page.next_seq, run.last_seq);
                assert_eq!(
                    page.events
                        .iter()
                        .filter(|event| event.event_type == "tool-result")
                        .count(),
                    2
                );
                runtime
                    .approve_tool_call(run_id, approval_id)
                    .await
                    .unwrap();
            }
            _ => panic!("unknown operation"),
        }
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    });
}

#[cfg(feature = "test-hooks")]
fn spawn_parallel(dir: &Path, action: &str, mode: &str) -> Process {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--ignored", "--exact", "parallel_harness", "--nocapture"])
        .env("RUZA_PARALLEL_DIR", dir)
        .env("RUZA_PARALLEL_ACTION", action)
        .env("RUZA_PARALLEL_MODE", mode)
        .env_remove("RUZA_TEST_COMMIT_BARRIER")
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    if mode == "commit" {
        command.env("RUZA_TEST_COMMIT_BARRIER", dir);
    }
    Process(command.spawn().unwrap())
}

#[cfg(feature = "test-hooks")]
#[test]
fn parallel_committed_branch_survives_all_crash_windows() {
    for mode in ["before", "after", "commit"] {
        let dir = tempfile::tempdir().unwrap();
        finish(spawn_parallel(dir.path(), "prepare", "normal"));
        assert_eq!(
            fs::read_to_string(dir.path().join("parallel-first")).unwrap(),
            "once\n"
        );
        let marker = if mode == "commit" {
            "commit-ready"
        } else {
            "barrier"
        };
        crash_at_barrier(
            spawn_parallel(dir.path(), "approve", mode),
            dir.path(),
            marker,
        );
        if mode != "commit" {
            finish(spawn_parallel(dir.path(), "resolve", "normal"));
        }
        finish(spawn_parallel(dir.path(), "verify", "normal"));
        assert_eq!(
            fs::read_to_string(dir.path().join("parallel-first")).unwrap(),
            "once\n"
        );
        if mode == "before" {
            assert!(!dir.path().join("parallel-second").exists());
        } else {
            assert_eq!(
                fs::read_to_string(dir.path().join("parallel-second")).unwrap(),
                "once\n"
            );
        }
    }
}

fn multi_agent_registry(dir: &Path, mode: &str) -> Registry {
    let mut registry = Registry::new();
    for (name, approval) in [("agent_first", false), ("agent_second", true)] {
        let dir = dir.to_path_buf();
        let mode = mode.to_owned();
        let name_owned = name.to_owned();
        registry
            .register_async_tool::<Value, Value, _, _>(name, "1", approval, move |_, input| {
                let dir = dir.clone();
                let mode = mode.clone();
                let name = name_owned.clone();
                async move {
                    if name == "agent_second" && mode == "before" {
                        fs::write(dir.join("barrier"), "started").unwrap();
                        std::future::pending::<()>().await;
                    }
                    writeln!(
                        fs::OpenOptions::new()
                            .create(true)
                            .append(true)
                            .open(dir.join(&name))
                            .unwrap(),
                        "once"
                    )
                    .unwrap();
                    if name == "agent_second" && mode == "after" {
                        fs::write(dir.join("barrier"), "effect").unwrap();
                        std::future::pending::<()>().await;
                    }
                    Ok(input)
                }
            })
            .unwrap();
        let content = ScriptedTurn::tool_call(
            format!("{name}-wire"),
            name.to_owned(),
            json!({"value":"input"}),
        );
        let turn = |content: Vec<ScriptedTurn>| content.into_iter().collect::<ScriptedTurn>();
        registry
            .register_agent(AgentDefinition {
                id: name.into(),
                version: "1".into(),
                model: AgentModel::Scripted {
                    turns: vec![turn(vec![content]), turn(vec![ScriptedTurn::text("done")])],
                },
                instructions: "test".into(),
                tools: vec![name.into()],
                delegates: Vec::new(),
                delegate_descriptions: Default::default(),
                max_steps: 3,
                model_settings: ruza::ModelSettings {
                    max_output_tokens: 1024,
                    timeout: ruza::ModelTimeoutSettings { step_ms: 120_000 },
                    temperature: None,
                    top_p: None,
                    ..Default::default()
                },
                structured_output: None,
                ruza_max_output_retries: 0,
                max_processor_retries: 0,
                input_processors: vec![],
                output_processors: vec![],
                max_concurrent_tools: 8,
                tool_result_processors: vec![],
                llm_response_processors: vec![],
                context_budget: None,
                response_cache: None,
                fallback_models: Vec::new(),
                tool_search: None,
            })
            .unwrap();
    }
    registry
        .register_workflow(Workflow::new(
            "agents",
            "1",
            WorkflowNode::Parallel {
                id: "root".into(),
                branches: vec![
                    WorkflowNode::Agent {
                        id: "first".into(),
                        agent_id: "agent_first".into(),
                        version: "1".into(),
                    },
                    WorkflowNode::Agent {
                        id: "second".into(),
                        agent_id: "agent_second".into(),
                        version: "1".into(),
                    },
                ],
                max_concurrency: 2,
            },
        ))
        .unwrap();
    registry
}

#[test]
#[ignore]
fn multi_agent_harness() {
    let Ok(dir) = std::env::var("RUZA_AGENTS_DIR") else {
        return;
    };
    let dir = PathBuf::from(dir);
    let action = std::env::var("RUZA_AGENTS_ACTION").unwrap();
    let mode = std::env::var("RUZA_AGENTS_MODE").unwrap();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let runtime = Runtime::open(
            dir.join("workspace.sqlite"),
            multi_agent_registry(&dir, &mode),
        )
        .await
        .unwrap();
        if action == "prepare" {
            let thread = runtime.create_thread(None, None).await.unwrap();
            let run = runtime
                .start(StartRun::new(
                    "agents",
                    thread.id,
                    Target::new(TargetKind::Workflow, "agents"),
                    json!("input"),
                ))
                .await
                .unwrap();
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                let current = runtime.get_run(&run.id).await.unwrap();
                let first_done = runtime.nodes(&run.id).await.unwrap().iter().any(|node| {
                    node.key.node_path.last().is_some_and(|id| id == "first")
                        && node.kind == ruza::NodeKind::Agent
                        && node.status == ruza::NodeStatus::Success
                });
                if let Some(approval) = current.pending_approvals.first()
                    && first_done
                {
                    fs::write(
                        dir.join("agents-ids.json"),
                        serde_json::to_vec(&json!({"run":run.id,"approval":approval.call_id}))
                            .unwrap(),
                    )
                    .unwrap();
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for first agent completion and second agent approval: {:?}",
                    current.status
                );
                tokio::task::yield_now().await;
            }
            runtime.shutdown(Duration::from_secs(2)).await.unwrap();
            return;
        }
        let ids: Value =
            serde_json::from_slice(&fs::read(dir.join("agents-ids.json")).unwrap()).unwrap();
        let run_id = &ruza::RunId::from(ids["run"].as_str().unwrap());
        let approval_id = &ruza::CallId::from(ids["approval"].as_str().unwrap());
        match action.as_str() {
            "approve" => {
                runtime
                    .approve_tool_call(run_id, approval_id)
                    .await
                    .unwrap();
                std::future::pending::<()>().await;
            }
            "resolve" => {
                until(&runtime, run_id, RunStatus::OutcomeUnknown).await;
                let events = runtime.events(run_id, 0, 100).await.unwrap();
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
                        run_id,
                        call,
                        Resolution::Completed {
                            output: json!({"value":"confirmed"}),
                        },
                    )
                    .await
                    .unwrap();
                until(&runtime, run_id, RunStatus::Success).await;
            }
            "verify" => {
                let run = until(&runtime, run_id, RunStatus::Success).await;
                let page = runtime.events(run_id, 0, 100).await.unwrap();
                assert_eq!(page.next_seq, run.last_seq);
                assert_eq!(
                    page.events
                        .iter()
                        .filter(|event| event.event_type == "tool-result")
                        .count(),
                    2
                );
                runtime
                    .approve_tool_call(run_id, approval_id)
                    .await
                    .unwrap();
            }
            _ => panic!("unknown operation"),
        }
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    });
}
#[cfg(feature = "test-hooks")]
fn spawn_multi_agent(dir: &Path, action: &str, mode: &str) -> Process {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--ignored", "--exact", "multi_agent_harness", "--nocapture"])
        .env("RUZA_AGENTS_DIR", dir)
        .env("RUZA_AGENTS_ACTION", action)
        .env("RUZA_AGENTS_MODE", mode)
        .env_remove("RUZA_TEST_COMMIT_BARRIER")
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    if mode == "commit" {
        command.env("RUZA_TEST_COMMIT_BARRIER", dir);
    }
    Process(command.spawn().unwrap())
}
#[cfg(feature = "test-hooks")]
#[test]
fn parallel_agents_preserve_completed_sibling_across_crash_windows() {
    for mode in ["before", "after", "commit"] {
        let dir = tempfile::tempdir().unwrap();
        finish(spawn_multi_agent(dir.path(), "prepare", "normal"));
        assert_eq!(
            fs::read_to_string(dir.path().join("agent_first")).unwrap(),
            "once\n"
        );
        let marker = if mode == "commit" {
            "commit-ready"
        } else {
            "barrier"
        };
        crash_at_barrier(
            spawn_multi_agent(dir.path(), "approve", mode),
            dir.path(),
            marker,
        );
        if mode != "commit" {
            finish(spawn_multi_agent(dir.path(), "resolve", "normal"));
        }
        finish(spawn_multi_agent(dir.path(), "verify", "normal"));
        assert_eq!(
            fs::read_to_string(dir.path().join("agent_first")).unwrap(),
            "once\n"
        );
        if mode == "before" {
            assert!(!dir.path().join("agent_second").exists());
        } else {
            assert_eq!(
                fs::read_to_string(dir.path().join("agent_second")).unwrap(),
                "once\n"
            );
        }
    }
}

fn foreach_registry(dir: &Path, mode: &str) -> Registry {
    let mut registry = Registry::new();
    let dir = dir.to_path_buf();
    let mode = mode.to_owned();
    registry
        .register_async_tool::<u64, u64, _, _>("item", "1", true, move |_, input| {
            let dir = dir.clone();
            let mode = mode.clone();
            async move {
                if input == 1 && mode == "before" {
                    fs::write(dir.join("barrier"), "started").unwrap();
                    std::future::pending::<()>().await;
                }
                writeln!(
                    fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(dir.join(format!("item-{input}")))
                        .unwrap(),
                    "once"
                )
                .unwrap();
                if input == 1 && mode == "after" {
                    fs::write(dir.join("barrier"), "effect").unwrap();
                    std::future::pending::<()>().await;
                }
                Ok(input)
            }
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "foreach",
            "1",
            WorkflowNode::for_each("each", WorkflowNode::tool("item", "item"), 1),
        ))
        .unwrap();
    registry
}

#[test]
#[ignore]
fn foreach_harness() {
    let Ok(dir) = std::env::var("RUZA_FOREACH_DIR") else {
        return;
    };
    let dir = PathBuf::from(dir);
    let action = std::env::var("RUZA_FOREACH_ACTION").unwrap();
    let mode = std::env::var("RUZA_FOREACH_MODE").unwrap();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let runtime = Runtime::open(dir.join("workspace.sqlite"), foreach_registry(&dir, &mode))
            .await
            .unwrap();
        if action == "prepare" {
            let thread = runtime.create_thread(None, None).await.unwrap();
            let run = runtime
                .start(StartRun::new(
                    "foreach",
                    thread.id,
                    Target::new(TargetKind::Workflow, "foreach"),
                    json!([0, 1, 2]),
                ))
                .await
                .unwrap();
            let first = until(&runtime, &run.id, RunStatus::Suspended).await;
            assert!((1..=3).contains(&first.pending_approvals.len()));
            assert_eq!(first.pending_approvals[0].input, json!(0));
            runtime
                .approve_tool_call(&first.id, &first.pending_approvals[0].call_id)
                .await
                .unwrap();
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                let current = runtime.get_run(&run.id).await.unwrap();
                // Later approvals may register early; the cold-recovery baseline must wait until the first result is really committed.
                let nodes = runtime.nodes(&run.id).await.unwrap();
                let first_completed = nodes.iter().any(|node| {
                    node.key.iteration_path == vec![0]
                        && node.kind == ruza::NodeKind::Tool
                        && node.status == ruza::NodeStatus::Success
                });
                if let Some(approval) = current
                    .pending_approvals
                    .iter()
                    .find(|item| item.input == json!(1))
                    && first_completed
                {
                    fs::write(
                        dir.join("foreach-ids.json"),
                        serde_json::to_vec(&json!({"run":run.id,"approval":approval.call_id}))
                            .unwrap(),
                    )
                    .unwrap();
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for second item approval"
                );
                tokio::task::yield_now().await;
            }
            assert_eq!(fs::read_to_string(dir.join("item-0")).unwrap(), "once\n");
            assert!(!dir.join("item-2").exists());
            runtime.shutdown(Duration::from_secs(2)).await.unwrap();
            return;
        }
        let ids: Value =
            serde_json::from_slice(&fs::read(dir.join("foreach-ids.json")).unwrap()).unwrap();
        let run_id = &ruza::RunId::from(ids["run"].as_str().unwrap());
        let approval = &ruza::CallId::from(ids["approval"].as_str().unwrap());
        match action.as_str() {
            "approve" => {
                runtime.approve_tool_call(run_id, approval).await.unwrap();
                std::future::pending::<()>().await;
            }
            "resolve" => {
                until(&runtime, run_id, RunStatus::OutcomeUnknown).await;
                assert!(!dir.join("item-2").exists());
                let events = runtime.events(run_id, 0, 100).await.unwrap();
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
                    .resolve(run_id, call, Resolution::Completed { output: json!(1) })
                    .await
                    .unwrap();
            }
            "verify" => {
                let deadline = Instant::now() + Duration::from_secs(10);
                loop {
                    let current = runtime.get_run(run_id).await.unwrap();
                    if let Some(third) = current
                        .pending_approvals
                        .iter()
                        .find(|item| item.input == json!(2))
                    {
                        runtime
                            .approve_tool_call(&third.run_id, &third.call_id)
                            .await
                            .unwrap();
                        break;
                    }
                    assert!(
                        Instant::now() < deadline,
                        "timed out waiting for third item approval: {:?}",
                        current.status
                    );
                    tokio::task::yield_now().await;
                }
                let done = until(&runtime, run_id, RunStatus::Success).await;
                assert_eq!(done.output, Some(json!([0, 1, 2])));
            }
            _ => panic!("unknown operation"),
        }
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    });
}
#[cfg(feature = "test-hooks")]
fn spawn_foreach(dir: &Path, action: &str, mode: &str) -> Process {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--ignored", "--exact", "foreach_harness", "--nocapture"])
        .env("RUZA_FOREACH_DIR", dir)
        .env("RUZA_FOREACH_ACTION", action)
        .env("RUZA_FOREACH_MODE", mode)
        .env_remove("RUZA_TEST_COMMIT_BARRIER")
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    if mode == "commit" {
        command.env("RUZA_TEST_COMMIT_BARRIER", dir);
    }
    Process(command.spawn().unwrap())
}
#[cfg(feature = "test-hooks")]
#[test]
fn foreach_completed_items_survive_three_crash_windows() {
    for mode in ["before", "after", "commit"] {
        let dir = tempfile::tempdir().unwrap();
        finish(spawn_foreach(dir.path(), "prepare", "normal"));
        let marker = if mode == "commit" {
            "commit-ready"
        } else {
            "barrier"
        };
        crash_at_barrier(
            spawn_foreach(dir.path(), "approve", mode),
            dir.path(),
            marker,
        );
        assert_eq!(
            fs::read_to_string(dir.path().join("item-0")).unwrap(),
            "once\n"
        );
        assert!(!dir.path().join("item-2").exists());
        if mode != "commit" {
            finish(spawn_foreach(dir.path(), "resolve", "normal"));
        }
        finish(spawn_foreach(dir.path(), "verify", "normal"));
        assert_eq!(
            fs::read_to_string(dir.path().join("item-0")).unwrap(),
            "once\n"
        );
        if mode == "before" {
            assert!(!dir.path().join("item-1").exists());
        } else {
            assert_eq!(
                fs::read_to_string(dir.path().join("item-1")).unwrap(),
                "once\n"
            );
        }
        assert_eq!(
            fs::read_to_string(dir.path().join("item-2")).unwrap(),
            "once\n"
        );
    }
}

fn task_registry(dir: &Path) -> Registry {
    let mut registry = Registry::new();
    let effect = dir.join("task-effect");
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
            "task-flow",
            "1",
            WorkflowNode::tool("effect", "effect"),
        ))
        .unwrap();
    registry
}
#[test]
#[ignore]
fn task_recovery_harness() {
    let Ok(dir) = std::env::var("RUZA_TASK_DIR") else {
        return;
    };
    let dir = PathBuf::from(dir);
    let action = std::env::var("RUZA_TASK_ACTION").unwrap();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let runtime = Runtime::open(dir.join("workspace.sqlite"), task_registry(&dir))
            .await
            .unwrap();
        if action == "prepare" {
            let task = runtime
                .enqueue_task(ruza::harness::TaskSpec {
                    request_id: "task-request".into(),
                    target: ruza::DefinitionRef {
                        kind: ruza::DefinitionKind::Workflow,
                        id: "task-flow".into(),
                        version: "1".into(),
                    },
                    input: json!("input"),
                    due_at: chrono::Utc::now() + chrono::Duration::seconds(2),
                })
                .await
                .unwrap();
            assert!(task.run_id.is_none());
            fs::write(dir.join("task-id"), task.id).unwrap();
            runtime.shutdown(Duration::from_secs(2)).await.unwrap();
            return;
        }
        let task_id = fs::read_to_string(dir.join("task-id")).unwrap();
        if action == "dispatch" {
            std::future::pending::<()>().await;
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        let run_id = loop {
            let task = runtime.get_task(&task_id).await.unwrap();
            if let Some(run_id) = task.run_id {
                break run_id;
            }
            assert!(
                Instant::now() < deadline,
                "task not bound after cold start: {:?}",
                task.enqueue_state
            );
            tokio::task::yield_now().await;
        };
        assert_eq!(fs::read_to_string(dir.join("bound-run")).unwrap(), run_id);
        until(&runtime, &run_id, RunStatus::Success).await;
        assert_eq!(runtime.list_runs(None).await.unwrap().len(), 1);
        assert_eq!(
            fs::read_to_string(dir.join("task-effect")).unwrap(),
            "once\n"
        );
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    });
}
#[cfg(feature = "test-hooks")]
fn spawn_task_recovery(dir: &Path, action: &str) -> Process {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args([
            "--ignored",
            "--exact",
            "task_recovery_harness",
            "--nocapture",
        ])
        .env("RUZA_TASK_DIR", dir)
        .env("RUZA_TASK_ACTION", action)
        .env_remove("RUZA_TEST_COMMIT_BARRIER")
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    if action == "dispatch" {
        command.env("RUZA_TEST_COMMIT_BARRIER", dir);
    }
    Process(command.spawn().unwrap())
}
#[cfg(feature = "test-hooks")]
#[test]
fn queued_task_binding_survives_process_crash_before_schedule() {
    let dir = tempfile::tempdir().unwrap();
    finish(spawn_task_recovery(dir.path(), "prepare"));
    assert!(!dir.path().join("task-effect").exists());
    crash_at_barrier(
        spawn_task_recovery(dir.path(), "dispatch"),
        dir.path(),
        "commit-ready",
    );
    let path = dir.path().join("workspace.sqlite");
    let task_id = fs::read_to_string(dir.path().join("task-id")).unwrap();
    let run_id = tokio::runtime::Runtime::new().unwrap().block_on(async {
        let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", path.display()))
            .await
            .unwrap();
        let id: String = sqlx::query_scalar("SELECT run_id FROM tasks WHERE id=?")
            .bind(&task_id)
            .fetch_one(&pool)
            .await
            .unwrap();
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM runs")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 1);
        pool.close().await;
        id
    });
    assert!(!dir.path().join("task-effect").exists());
    fs::write(dir.path().join("bound-run"), run_id).unwrap();
    finish(spawn_task_recovery(dir.path(), "verify"));
    finish(spawn_task_recovery(dir.path(), "verify"));
    assert_eq!(
        fs::read_to_string(dir.path().join("task-effect")).unwrap(),
        "once\n"
    );
}

fn memory_crash_registry() -> Registry {
    use ruza::memory::WorkingMemoryTarget;
    let mut registry = Registry::new();
    registry
        .register_working_memory_tool(WorkingMemoryTarget::Thread, true)
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "memory-flow",
            "1",
            WorkflowNode::tool("update", "ruza_memory_update"),
        ))
        .unwrap();
    let name = "ruza_memory_update";
    let turn = |content: Vec<ScriptedTurn>| content.into_iter().collect::<ScriptedTurn>();
    let call = ScriptedTurn::tool_call(
        "memory-call",
        name,
        json!({"expected_revision":0,"content":"save"}),
    );
    let mut agent = AgentDefinition::new(
        "memory-agent",
        "1",
        AgentModel::Scripted {
            turns: vec![turn(vec![call]), turn(vec![ScriptedTurn::text("done")])],
        },
    );
    agent.tools = vec![name.into()];
    registry.register_agent(agent).unwrap();
    registry
}
#[test]
#[ignore]
fn memory_crash_harness() {
    let Ok(dir) = std::env::var("RUZA_MEMORY_DIR") else {
        return;
    };
    let dir = PathBuf::from(dir);
    let action = std::env::var("RUZA_MEMORY_ACTION").unwrap();
    let kind = std::env::var("RUZA_MEMORY_KIND").unwrap();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let runtime=Runtime::open(dir.join("workspace.sqlite"),memory_crash_registry()).await.unwrap();
        if action=="prepare" {
            let thread=runtime.create_thread(None,None).await.unwrap();
            let (target,input)=if kind=="agent" { (Target::new(TargetKind::Agent,"memory-agent"),json!("save")) } else { (Target::new(TargetKind::Workflow,"memory-flow"),json!({"expected_revision":0,"content":"save"})) };
            let run=runtime.start(StartRun::new("memory",thread.id.clone(),target,input)).await.unwrap();
            let waiting=until(&runtime,&run.id,RunStatus::Suspended).await;
            let scope=ruza::memory::MemoryScope { resource_id:thread.resource_id.clone(),thread_id:Some(thread.id.clone()) };
            assert!(runtime.get_working_memory(&scope).await.unwrap().is_none());
            fs::write(dir.join("memory-ids.json"),serde_json::to_vec(&json!({"run":run.id,"approval":waiting.pending_approvals[0].call_id,"thread":thread.id,"resource":thread.resource_id})).unwrap()).unwrap();
            runtime.shutdown(Duration::from_secs(2)).await.unwrap(); return;
        }
        let ids:Value=serde_json::from_slice(&fs::read(dir.join("memory-ids.json")).unwrap()).unwrap();
        let run_id=&ruza::RunId::from(ids["run"].as_str().unwrap()); let approval=&ruza::CallId::from(ids["approval"].as_str().unwrap());
        if action=="approve" { runtime.approve_tool_call(run_id, approval).await.unwrap(); std::future::pending::<()>().await; }
        let done=until(&runtime,run_id,RunStatus::Success).await;
        let scope=ruza::memory::MemoryScope { resource_id:ids["resource"].as_str().unwrap().into(),thread_id:Some(ids["thread"].as_str().unwrap().into()) };
        let memory=runtime.get_working_memory(&scope).await.unwrap().unwrap(); assert_eq!(memory.revision,1); assert_eq!(memory.content,"save");
        let page=runtime.events(run_id,0,100).await.unwrap(); assert_eq!(page.next_seq,done.last_seq);
        assert_eq!(page.events.iter().filter(|event|event.event_type=="tool-result").count(),1);
        assert!(!page.events.iter().any(|event|event.event_type=="ruza-tool-outcome-unknown"));
        let completed=page.events.iter().find(|event|event.event_type=="tool-result").unwrap(); assert_eq!(completed.payload["result"]["revision"],json!(1));
        runtime.approve_tool_call(run_id, approval).await.unwrap();
        assert_eq!(runtime.get_working_memory(&scope).await.unwrap().unwrap().revision,1);
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    });
}
#[cfg(feature = "test-hooks")]
fn spawn_memory_crash(dir: &Path, action: &str, kind: &str) -> Process {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args([
            "--ignored",
            "--exact",
            "memory_crash_harness",
            "--nocapture",
        ])
        .env("RUZA_MEMORY_DIR", dir)
        .env("RUZA_MEMORY_ACTION", action)
        .env("RUZA_MEMORY_KIND", kind)
        .env_remove("RUZA_TEST_COMMIT_BARRIER")
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    if action == "approve" {
        command.env("RUZA_TEST_COMMIT_BARRIER", dir);
    }
    Process(command.spawn().unwrap())
}
#[cfg(feature = "test-hooks")]
#[test]
fn working_memory_commit_survives_process_crash() {
    for kind in ["workflow", "agent"] {
        let dir = tempfile::tempdir().unwrap();
        finish(spawn_memory_crash(dir.path(), "prepare", kind));
        crash_at_barrier(
            spawn_memory_crash(dir.path(), "approve", kind),
            dir.path(),
            "commit-ready",
        );
        let path = dir.path().join("workspace.sqlite");
        let ids: Value =
            serde_json::from_slice(&fs::read(dir.path().join("memory-ids.json")).unwrap()).unwrap();
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", path.display())).await.unwrap();
            let revision: i64 = sqlx::query_scalar("SELECT revision FROM working_memory WHERE scope_kind='thread' AND scope_id=?").bind(ids["thread"].as_str().unwrap()).fetch_one(&pool).await.unwrap();
            let status: String = sqlx::query_scalar("SELECT status FROM calls WHERE run_id=? AND tool_id='ruza_memory_update'").bind(ids["run"].as_str().unwrap()).fetch_one(&pool).await.unwrap();
            let events: i64 = sqlx::query_scalar("SELECT count(*) FROM events WHERE run_id=? AND json_extract(data,'$.type')='tool-result'").bind(ids["run"].as_str().unwrap()).fetch_one(&pool).await.unwrap();
            assert_eq!(revision, 1);
            assert_eq!(status, "completed");
            assert_eq!(events, 1);
            pool.close().await;
        });
        finish(spawn_memory_crash(dir.path(), "verify", kind));
        finish(spawn_memory_crash(dir.path(), "verify", kind));
    }
}
