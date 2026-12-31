use ruza::{
    AgentConfig, AgentDefinition, AgentModel, Error, Registry, RunStatus, Runtime, ScriptedTurn,
    StartRun, Target, TargetKind, Workflow, WorkflowNode,
};
use serde_json::{Value, json};
use std::time::Duration;

fn legacy_config() -> Value {
    json!({"model_ref":{"id":"model","version":"1"},"instructions":"test","tool_refs":[],
        "limits":{"max_turns":4,"model_timeout_ms":1500,"max_output_tokens":128},
        "output_schema":null,"output_retries":2})
}

#[test]
fn legacy_options_datasets_and_requests_read_old_write_new_and_reject_duplicates() {
    let config: AgentConfig = serde_json::from_value(legacy_config()).unwrap();
    let wire = serde_json::to_value(&config).unwrap();
    assert_eq!(config.max_steps, 4);
    assert_eq!(
        wire["model_settings"],
        json!({"max_output_tokens":128,"timeout":{"step_ms":1500}})
    );
    assert_eq!(wire["ruza_max_output_retries"], 2);
    assert!(wire["structured_output"].is_null());
    for old in ["limits", "output_schema", "output_retries"] {
        assert!(wire.get(old).is_none());
    }
    for (key, value) in [
        ("max_steps", json!(4)),
        ("model_settings", Value::Null),
        ("structured_output", Value::Null),
        ("ruza_max_output_retries", json!(2)),
    ] {
        let mut old = legacy_config();
        old[key] = value;
        assert!(
            serde_json::from_value::<AgentConfig>(old).is_err(),
            "dual representation must be rejected: {key}"
        );
    }
    let mut unknown = wire.clone();
    unknown["unsupported"] = json!(1);
    assert!(serde_json::from_value::<AgentConfig>(unknown).is_err());
    let mut old_schema = legacy_config();
    old_schema["output_schema"] = json!({"type":"object","properties":{"output_schema":{"type":"string"},"max_turns":{"type":"number"}}});
    let parsed: AgentConfig = serde_json::from_value(old_schema.clone()).unwrap();
    assert_eq!(
        serde_json::to_value(parsed).unwrap()["structured_output"]["schema"],
        old_schema["output_schema"]
    );

    let old_dataset = json!({"reference":{"id":"set","version":3},"cases":[{"id":"item","input":{"cases":"user"},"expected":{"max_tokens":7}}]});
    let dataset: ruza::eval::DatasetVersion = serde_json::from_value(old_dataset.clone()).unwrap();
    let new_dataset = serde_json::to_value(&dataset).unwrap();
    assert_eq!(new_dataset["items"], old_dataset["cases"]);
    assert!(new_dataset.get("cases").is_none());
    let mut duplicate = old_dataset.clone();
    duplicate["items"] = Value::Null;
    assert!(serde_json::from_value::<ruza::eval::DatasetVersion>(duplicate).is_err());
    let request = json!({"request_id":"old","thread_id":"thread","target":{"kind":"agent","id":"agent"},"input":{"max_messages":9},"context_window":{"max_messages":2,"max_chars":100}});
    let parsed: StartRun = serde_json::from_value(request.clone()).unwrap();
    let new_request = serde_json::to_value(&parsed).unwrap();
    assert_eq!(
        new_request["context_window"],
        json!({"last_messages":2,"max_chars":100})
    );
    assert_eq!(new_request["input"], request["input"]);
    let mut duplicate = request;
    duplicate["context_window"]["last_messages"] = Value::Null;
    assert!(serde_json::from_value::<StartRun>(duplicate).is_err());
}

#[test]
fn legacy_run_missing_result_fields_keeps_unknown_historical_evidence() {
    let run: ruza::Run = serde_json::from_value(json!({
        "id":"run", "thread_id":"thread", "target":{"kind":"agent","id":"agent"},
        "status":"success", "last_seq":0, "input":null, "output":"done", "error":null,
        "pending_approvals":[], "created_at":"old", "updated_at":"old"
    }))
    .unwrap();
    assert!(run.finish_reason.is_none());
    assert!(run.suspended.is_empty());
    assert!(run.suspend_payload.is_none());
    let wire = serde_json::to_value(run).unwrap();
    assert!(wire["finish_reason"].is_null());
    assert_eq!(wire["suspended"], json!([]));
    assert!(wire["suspend_payload"].is_null());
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
                    RunStatus::Failed | RunStatus::Canceled | RunStatus::Tripwire
                ),
                "unexpected run terminal status: {run:?}"
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("timed out waiting for run status")
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("approve", "1", true, |_, value| Ok(value))
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "agent",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("call", "approve", json!({})),
                        ScriptedTurn::text("done"),
                    ],
                },
            )
            .with_tools(["approve"]),
        )
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "mixed",
            "1",
            WorkflowNode::Parallel {
                id: "root".into(),
                max_concurrency: 4,
                branches: vec![
                    WorkflowNode::Agent {
                        id: "agent".into(),
                        agent_id: "agent".into(),
                        version: "1".into(),
                    },
                    WorkflowNode::wait_input::<String>("input", "Please enter input"),
                    WorkflowNode::ruza_wait_signal::<String>("signal", "ready"),
                    WorkflowNode::sleep_until("timer", "2099-01-01T00:00:00Z"),
                ],
            },
        ))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "loop",
            "1",
            WorkflowNode::for_each(
                "each",
                WorkflowNode::wait_input::<String>("input", "enter item by item"),
                3,
            ),
        ))
        .unwrap();
    registry
}

#[tokio::test]
async fn old_request_alias_replay_is_idempotent_and_real_definition_change_conflicts() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("db.sqlite");
    let runtime = Runtime::open(&db, registry()).await.unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let old = json!({"request_id":"same","thread_id":thread.id,"target":{"kind":"agent","id":"agent"},"input":"hello","context_window":{"max_messages":2,"max_chars":100}});
    let request: StartRun = serde_json::from_value(old).unwrap();
    let run = runtime.start(request.clone()).await.unwrap();
    until(&runtime, &run.id, RunStatus::Suspended).await;
    let replay: StartRun = serde_json::from_value(serde_json::to_value(request).unwrap()).unwrap();
    assert_eq!(runtime.start(replay).await.unwrap().id, run.id);
    assert_eq!(runtime.list_runs(Some(&thread.id)).await.unwrap().len(), 1);
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    drop(runtime);
    let mut changed = Registry::new();
    changed
        .register_tool::<Value, Value, _>("approve", "1", true, |_, value| Ok(value))
        .unwrap();
    let mut agent = AgentDefinition::new(
        "agent",
        "1",
        AgentModel::Scripted {
            turns: vec![
                ScriptedTurn::tool_call("call", "approve", json!({})),
                ScriptedTurn::text("done"),
            ],
        },
    )
    .with_tools(["approve"]);
    agent.max_steps += 1;
    changed.register_agent(agent).unwrap();
    assert!(matches!(
        Runtime::open(&db, changed).await,
        Err(Error::Conflict(_))
    ));
}

#[tokio::test]
async fn root_agent_and_mixed_nested_waits_expose_only_unresolved_public_details() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db.sqlite"), registry())
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(
            StartRun::new(
                "root",
                &thread.id,
                Target::new(TargetKind::Agent, "agent"),
                json!("PRIVATE_INPUT"),
            )
            .with_request_context(json!({"private":"PRIVATE_CONTEXT"})),
        )
        .await
        .unwrap();
    let pending = until(&runtime, &run.id, RunStatus::Suspended).await;
    assert_eq!(
        serde_json::to_value(&pending).unwrap()["finish_reason"],
        "suspended"
    );
    assert_eq!(pending.suspended.len(), 1);
    assert_eq!(
        pending.suspend_payload.as_ref().unwrap().suspensions.len(),
        1
    );
    runtime
        .approve_tool_call(&pending.id, &pending.pending_approvals[0].call_id)
        .await
        .unwrap();
    let done = until(&runtime, &run.id, RunStatus::Success).await;
    assert!(done.suspended.is_empty());
    assert!(done.suspend_payload.is_none());

    let run = runtime
        .start(
            StartRun::new(
                "mixed",
                &thread.id,
                Target::new(TargetKind::Workflow, "mixed"),
                json!("PRIVATE_INPUT"),
            )
            .with_request_context(json!({"private":"PRIVATE_CONTEXT"})),
        )
        .await
        .unwrap();
    let pending = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let run = runtime.get_run(&run.id).await.unwrap();
            if run
                .suspend_payload
                .as_ref()
                .is_some_and(|p| p.suspensions.len() == 3)
                && runtime.waits(&run.id, true).await.unwrap().len() == 3
            {
                break run;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(pending.suspended.len(), 3);
    assert!(pending.finish_reason.is_none());
    let details = serde_json::to_value(&pending.suspend_payload).unwrap();
    let mut kinds = details["suspensions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["kind"].as_str().unwrap())
        .collect::<Vec<_>>();
    kinds.sort_unstable();
    assert_eq!(kinds, vec!["approval", "input", "signal"]);
    let text = details.to_string();
    assert!(!text.contains("PRIVATE_INPUT"));
    assert!(!text.contains("PRIVATE_CONTEXT"));
    runtime.cancel(&run.id).await.unwrap();
    let stopped = until(&runtime, &run.id, RunStatus::Canceled).await;
    assert!(stopped.suspended.is_empty());
    assert!(stopped.suspend_payload.is_none());
    assert!(stopped.finish_reason.is_none());
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test]
async fn parallel_loop_suspensions_deduplicate_paths_and_keep_iteration_identity() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db.sqlite"), registry())
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "loop",
            thread.id,
            Target::new(TargetKind::Workflow, "loop"),
            json!(["PRIVATE_A", "PRIVATE_B", "PRIVATE_C"]),
        ))
        .await
        .unwrap();
    let pending = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let run = runtime.get_run(&run.id).await.unwrap();
            if run
                .suspend_payload
                .as_ref()
                .is_some_and(|p| p.suspensions.len() == 3)
            {
                break run;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(pending.suspended.len(), 1);
    let suspensions = &pending.suspend_payload.as_ref().unwrap().suspensions;
    let mut iterations = suspensions
        .iter()
        .map(|s| s.iteration_path.clone())
        .collect::<Vec<_>>();
    iterations.sort();
    assert_eq!(iterations, vec![vec![0], vec![1], vec![2]]);
    assert!(
        suspensions
            .iter()
            .all(|s| s.node_path == pending.suspended[0])
    );
    let waits = runtime.waits(&run.id, true).await.unwrap();
    for wait in waits {
        runtime
            .resume(
                &wait.run_id,
                ruza::ResumeRequest::new(&wait.id, json!("PRIVATE_RESUMED"))
                    .with_node_instance_id(&wait.node_instance_id),
            )
            .await
            .unwrap();
        let current = runtime.get_run(&run.id).await.unwrap();
        let details = serde_json::to_string(&current.suspend_payload).unwrap();
        assert!(!details.contains("PRIVATE_RESUMED"));
        assert!(
            !current
                .suspend_payload
                .as_ref()
                .is_some_and(|p| p.suspensions.iter().any(|s| match &s.reason {
                    ruza::suspension::SuspensionReason::Input { wait_id, .. } =>
                        wait_id == &wait.id,
                    _ => false,
                }))
        );
    }
    let done = until(&runtime, &run.id, RunStatus::Success).await;
    assert!(done.suspended.is_empty());
    assert!(done.suspend_payload.is_none());
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}

fn projection(run: &ruza::Run) -> Value {
    json!({"suspended":run.suspended,"suspend_payload":run.suspend_payload,"finish_reason":run.finish_reason})
}

#[test]
#[ignore]
fn projection_cold_harness() {
    let Ok(dir) = std::env::var("RUZA_PROJ_DIR") else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    let action = std::env::var("RUZA_PROJ_ACTION").unwrap();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let runtime = Runtime::open(dir.join("db.sqlite"), registry())
            .await
            .unwrap();
        if action == "prepare" {
            let thread = runtime.create_thread(None, None).await.unwrap();
            let request = StartRun::new(
                "cold",
                thread.id,
                Target::new(TargetKind::Workflow, "mixed"),
                json!("PRIVATE_INPUT"),
            )
            .with_request_context(json!({"private":"PRIVATE_CONTEXT"}));
            let run = runtime.start(request.clone()).await.unwrap();
            let pending = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let run = runtime.get_run(&run.id).await.unwrap();
                    if run
                        .suspend_payload
                        .as_ref()
                        .is_some_and(|p| p.suspensions.len() == 3)
                        && runtime.waits(&run.id, true).await.unwrap().len() == 3
                    {
                        break run;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            std::fs::write(
                dir.join("state.json"),
                serde_json::to_vec(
                    &json!({"request":request,"run":pending.id,"projection":projection(&pending)}),
                )
                .unwrap(),
            )
            .unwrap();
        } else {
            let state: Value =
                serde_json::from_slice(&std::fs::read(dir.join("state.json")).unwrap()).unwrap();
            let run_id = &ruza::RunId::from(state["run"].as_str().unwrap());
            let current = runtime.get_run(run_id).await.unwrap();
            assert_eq!(projection(&current), state["projection"]);
            assert_eq!(
                projection(&runtime.list_runs(Some(&current.thread_id)).await.unwrap()[0]),
                state["projection"]
            );
            let replay = runtime
                .start(serde_json::from_value(state["request"].clone()).unwrap())
                .await
                .unwrap();
            assert_eq!(projection(&replay), state["projection"]);
            runtime.cancel(run_id).await.unwrap();
            let canceled = until(&runtime, run_id, RunStatus::Canceled).await;
            assert!(canceled.suspended.is_empty());
            assert!(canceled.suspend_payload.is_none());
        }
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    });
}

#[test]
fn mixed_suspension_projection_is_identical_after_new_process_restart() {
    struct Child(std::process::Child);
    impl Drop for Child {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let dir = tempfile::tempdir().unwrap();
    for action in ["prepare", "verify"] {
        let mut child = Child(
            std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--ignored",
                    "--exact",
                    "projection_cold_harness",
                    "--nocapture",
                ])
                .env("RUZA_PROJ_DIR", dir.path())
                .env("RUZA_PROJ_ACTION", action)
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::inherit())
                .spawn()
                .unwrap(),
        );
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                assert!(status.success(), "projection subprocess failed: {status}");
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "projection subprocess timed out"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}
