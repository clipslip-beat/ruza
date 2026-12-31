#![cfg(all(unix, feature = "test-hooks"))]

use axum::{Router, http::StatusCode, routing::post};
use ruza::{
    AgentDefinition, AgentModel, LanguageModel, Registry, Runtime, StartRun, Target, TargetKind,
    Workflow, WorkflowNode,
    processors::{ProcessorRef, abort},
};
use serde_json::{Value, json};
use std::{
    fs,
    path::Path,
    process::{Child, Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

fn registry(base: &str, mode: &str) -> Registry {
    let mut registry = Registry::new();
    let model = rig_core::providers::anthropic::AnthropicConfig::new("fixture-key")
        .with_base_url(base)
        .client()
        .completion("fixture");
    let mut agent = AgentDefinition::new(
        "agent",
        "1",
        AgentModel::instance("error-fixture", LanguageModel::from_rig(model)),
    )
    // Request counts below must show recovery alone, not live retries.
    .with_model_settings(ruza::ModelSettings::default().with_max_retries(0));
    if mode == "abort" {
        registry
            .processors_mut()
            .register_api_error("abort", "1", json!({}), |_, _, _| Err(abort()))
            .unwrap();
        agent = agent.with_output_processors(vec![ProcessorRef::new("abort", "1", json!({}))]);
    }
    registry.register_agent(agent).unwrap();
    registry
        .register_agent(AgentDefinition::new(
            "followup",
            "1",
            AgentModel::Scripted {
                turns: vec![ruza::ScriptedTurn::text("done")],
            },
        ))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "flow",
            "1",
            WorkflowNode::Agent {
                id: "nested".into(),
                agent_id: "agent".into(),
                version: "1".into(),
            },
        ))
        .unwrap();
    registry
}

#[test]
#[ignore = "independent process controlled by the SIGKILL recovery test"]
fn worker() {
    let Ok(dir) = std::env::var("MODEL_ERROR_DIR") else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    let base = std::env::var("MODEL_ERROR_BASE").unwrap();
    let mode = std::env::var("MODEL_ERROR_MODE").unwrap();
    let recover = std::env::var("MODEL_ERROR_RECOVER").is_ok();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let runtime = Runtime::open(dir.join("db.sqlite"), registry(&base, &mode))
            .await
            .unwrap();
        if recover {
            let id = ruza::RunId::from(fs::read_to_string(dir.join("run-id")).unwrap());
            let run = runtime.get_run(&id).await.unwrap();
            if std::env::var("MODEL_ERROR_CANCEL").is_ok() {
                let canceled = runtime.cancel(&id).await.unwrap();
                assert_eq!(canceled.status, ruza::RunStatus::Canceled);
                let followup = runtime
                    .generate_agent(StartRun::new(
                        "followup",
                        &run.thread_id,
                        Target::new(TargetKind::Agent, "followup"),
                        json!("continue"),
                    ))
                    .await
                    .unwrap();
                assert_eq!(followup.status, ruza::RunStatus::Success);
                let history = runtime.events(&id, 0, 100).await.unwrap();
                assert!(
                    history
                        .events
                        .iter()
                        .any(|event| event.payload.get("interrupted") == Some(&Value::Bool(true)))
                );
            }
            let events = runtime.events(&id, 0, 100).await.unwrap();
            fs::write(
                dir.join("recovered"),
                serde_json::to_vec(&json!({"run":run,"events":events.events})).unwrap(),
            )
            .unwrap();
            runtime.shutdown(Duration::from_secs(5)).await.unwrap();
        } else {
            let thread = runtime.create_thread(None, None).await.unwrap();
            let target = if mode == "workflow" {
                Target::new(TargetKind::Workflow, "flow")
            } else {
                Target::new(TargetKind::Agent, "agent")
            };
            let run = runtime
                .start(StartRun::new("request", thread.id, target, json!("go")))
                .await
                .unwrap();
            fs::write(dir.join("run-id"), run.id.as_str()).unwrap();
            std::future::pending::<()>().await;
        }
    });
}

struct Worker(Child);
impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn spawn(dir: &Path, base: &str, mode: &str, stage: Option<&str>, cancel: bool) -> Worker {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "worker", "--ignored", "--nocapture"])
        .env("MODEL_ERROR_DIR", dir)
        .env("MODEL_ERROR_BASE", base)
        .env("MODEL_ERROR_MODE", mode)
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    if let Some(stage) = stage {
        command
            .env("RUZA_TEST_MODEL_ERROR_BARRIER", dir)
            .env("RUZA_TEST_MODEL_ERROR_STAGE", stage);
    } else {
        command.env("MODEL_ERROR_RECOVER", "1");
    }
    if cancel {
        command.env("MODEL_ERROR_CANCEL", "1");
    }
    Worker(command.spawn().unwrap())
}
async fn file(path: &Path) {
    tokio::time::timeout(Duration::from_secs(15), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn known_model_failure_is_atomic_across_sigkill_windows() {
    for mode in ["root", "workflow", "abort"] {
        for stage in ["before", "after"] {
            let requests = Arc::new(AtomicUsize::new(0));
            let count = requests.clone();
            let router = Router::new().route("/v1/messages", post(move || {
                let count = count.clone();
                async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    (StatusCode::TOO_MANY_REQUESTS, r#"{"type":"error","error":{"type":"rate_limit_error","message":"private-body"}}"#)
                }
            }));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                axum::serve(listener, router).await.unwrap();
            });
            let dir = tempfile::tempdir().unwrap();
            let mut first = spawn(dir.path(), &base, mode, Some(stage), false);
            file(&dir.path().join("model-error-ready")).await;
            file(&dir.path().join("run-id")).await;
            first.0.kill().unwrap();
            let status = first.0.wait().unwrap();
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(status.signal(), Some(9));
            for _ in 0..2 {
                let mut reopened = spawn(dir.path(), &base, mode, None, false);
                let success = tokio::time::timeout(Duration::from_secs(15), async {
                    loop {
                        if let Some(status) = reopened.0.try_wait().unwrap() {
                            break status;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap();
                assert!(success.success());
                let saved: Value =
                    serde_json::from_slice(&fs::read(dir.path().join("recovered")).unwrap())
                        .unwrap();
                let expected = if stage == "before" {
                    "outcome_unknown"
                } else if mode == "abort" {
                    "tripwire"
                } else {
                    "failed"
                };
                assert_eq!(saved["run"]["status"], expected, "{mode}/{stage}: {saved}");
                if stage == "after" {
                    let expected_code = match mode {
                        "workflow" => "workflow_node_error",
                        "abort" => "processor_aborted",
                        _ => "provider_rate_limit",
                    };
                    assert_eq!(saved["run"]["error"]["code"], expected_code);
                }
                let events = saved["events"].as_array().unwrap();
                assert_eq!(
                    events
                        .iter()
                        .filter(|event| event["type"] == "step-finish")
                        .count(),
                    1
                );
                assert_eq!(
                    requests.load(Ordering::SeqCst),
                    1,
                    "recovery must never repeat the HTTP request"
                );
            }
            if stage == "before" {
                let mut canceled = spawn(dir.path(), &base, mode, None, true);
                let status = tokio::time::timeout(Duration::from_secs(15), async {
                    loop {
                        if let Some(status) = canceled.0.try_wait().unwrap() {
                            break status;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap();
                assert!(
                    status.success(),
                    "explicit cancel must release the interrupted model's thread"
                );
                assert_eq!(requests.load(Ordering::SeqCst), 1);
            }
            server.abort();
        }
    }
}
