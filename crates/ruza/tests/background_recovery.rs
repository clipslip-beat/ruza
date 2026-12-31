#![cfg(all(unix, feature = "test-hooks"))]
//! SIGKILL recovery uses a local HTTP fixture, never a live model vendor.

use axum::{Json, Router, routing::post};
use ruza::{
    AgentDefinition, AgentModel, DefinitionKind, DefinitionRef, LanguageModel, Registry, RunStatus,
    Runtime, StartRun, Target, TargetKind, Workflow, WorkflowNode,
};
use serde_json::{Value, json};
use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::Duration,
};

fn registry(dir: &Path, base: &str) -> Registry {
    let mut registry = Registry::new();
    let effect_dir = dir.to_path_buf();
    registry
        .register_async_tool::<Value, Value, _, _>("count", "1", false, move |context, input| {
            let dir = effect_dir.clone();
            async move {
                let mut file = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(dir.join("effects"))?;
                writeln!(file, "{}", context.run_id())?;
                file.sync_all()?;
                if fs::read_to_string(dir.join("mode")).ok().as_deref() == Some("effect_unknown") {
                    fs::write(dir.join("background-ready"), "effect_unknown")?;
                    std::future::pending::<()>().await;
                }
                Ok(input)
            }
        })
        .unwrap();
    registry
        .register_tool::<Value, Value, _>("hold", "1", true, |_, input| Ok(input))
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "work",
            "1",
            WorkflowNode::tool("count", "count"),
        ))
        .unwrap();
    registry
        .register_background_workflow(
            "launch",
            "1",
            DefinitionRef {
                kind: DefinitionKind::Workflow,
                id: "work".into(),
                version: "1".into(),
            },
        )
        .unwrap();
    let model = rig_core::providers::anthropic::AnthropicConfig::new("fixture-key")
        .with_base_url(base)
        .client()
        .completion("fixture");
    registry
        .register_agent(
            AgentDefinition::new(
                "parent",
                "1",
                AgentModel::instance("background-fixture", LanguageModel::from_rig(model)),
            )
            .with_tools(["launch", "hold"]),
        )
        .unwrap();
    registry
}

fn response(initial: bool) -> String {
    let mut events = vec![
        json!({"type":"message_start","message":{"id":"fixture","type":"message","role":"assistant","model":"fixture","content":[],"usage":{"input_tokens":1,"output_tokens":0}}}),
    ];
    if initial {
        for (index, name) in ["launch", "hold"].iter().enumerate() {
            events.extend([
                json!({"type":"content_block_start","index":index,"content_block":{"type":"tool_use","id":format!("call-{name}"),"name":name,"input":{}}}),
                json!({"type":"content_block_delta","index":index,"delta":{"type":"input_json_delta","partial_json":if *name == "launch" {"{\"input\":{\"value\":42}}"} else {"{\"value\":42}"}}}),
                json!({"type":"content_block_stop","index":index}),
            ]);
        }
    } else {
        events.extend([
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"received"}}),
            json!({"type":"content_block_stop","index":0}),
        ]);
    }
    events.extend([
        json!({"type":"message_delta","delta":{"stop_reason":if initial {"tool_use"} else {"end_turn"}},"usage":{"output_tokens":1}}),
        json!({"type":"message_stop"}),
    ]);
    events
        .into_iter()
        .map(|event| format!("data: {event}\n\n"))
        .collect()
}

async fn until_file(path: &Path) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("missing {}", path.display()));
}

#[test]
#[ignore = "subprocess entry point for the SIGKILL harness"]
fn background_worker() {
    let Ok(dir) = std::env::var("BACKGROUND_DIR") else {
        return;
    };
    let dir = PathBuf::from(dir);
    let base = std::env::var("BACKGROUND_BASE").unwrap();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let runtime = Runtime::open(dir.join("db.sqlite"), registry(&dir, &base))
            .await
            .unwrap();
        if std::env::var_os("BACKGROUND_RECOVER").is_none() {
            let thread = runtime.create_thread(None, None).await.unwrap();
            let run = runtime
                .start(StartRun::new(
                    "initial",
                    thread.id,
                    Target::new(TargetKind::Agent, "parent"),
                    json!("launch-marker"),
                ))
                .await
                .unwrap();
            fs::write(dir.join("parent-id"), run.id.as_str()).unwrap();
            std::future::pending::<()>().await;
        }
        let parent_id = ruza::RunId::from(fs::read_to_string(dir.join("parent-id")).unwrap());
        let parent = runtime.get_run(&parent_id).await.unwrap();
        if let Ok(mode) = fs::read_to_string(dir.join("mode")) {
            let runs = runtime.list_runs(None).await.unwrap();
            assert!(
                runtime
                    .list_thread_inbox(&parent.thread_id)
                    .await
                    .unwrap()
                    .is_empty()
            );
            if mode == "provider_unknown" {
                assert_eq!(parent.status, RunStatus::OutcomeUnknown);
                assert_eq!(runs.len(), 1);
                assert!(!dir.join("effects").exists());
            } else {
                assert_eq!(parent.status, RunStatus::Suspended);
                assert_eq!(runs.len(), 2);
                assert_eq!(
                    runs.iter()
                        .filter(|run| run.status == RunStatus::OutcomeUnknown)
                        .count(),
                    1
                );
                assert_eq!(
                    fs::read_to_string(dir.join("effects"))
                        .unwrap()
                        .lines()
                        .count(),
                    1
                );
            }
            fs::write(
                dir.join("audit.json"),
                serde_json::to_vec(&json!({"runs":runs})).unwrap(),
            )
            .unwrap();
            runtime.shutdown(Duration::from_secs(5)).await.unwrap();
            return;
        }
        let inbox = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let inbox = runtime.list_thread_inbox(&parent.thread_id).await.unwrap();
                if !inbox.is_empty() {
                    break inbox;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("background result was not queued");
        assert_eq!(inbox.len(), 1);
        let current = runtime.get_run(&parent_id).await.unwrap();
        if current.status != RunStatus::Success {
            assert_eq!(current.status, RunStatus::Suspended, "{current:?}");
            assert_eq!(inbox[0].status, ruza::harness::ThreadInboxStatus::Queued);
            assert!(
                inbox[0].run_id.is_none(),
                "busy parent must retain FIFO result"
            );
            assert_eq!(current.pending_approvals.len(), 1);
            runtime
                .approve_tool_call(&parent_id, &current.pending_approvals[0].call_id)
                .await
                .unwrap();
        }
        let completed = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let inbox = runtime.list_thread_inbox(&parent.thread_id).await.unwrap();
                if let Some(id) = &inbox[0].run_id {
                    let run = runtime.get_run(id).await.unwrap();
                    if run.status == RunStatus::Success {
                        break (inbox, run);
                    }
                    assert_ne!(run.status, RunStatus::Failed, "{run:?}");
                    assert_ne!(run.status, RunStatus::OutcomeUnknown, "{run:?}");
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("continuation did not finish");
        assert!(matches!(
            runtime
                .enqueue_thread_message(completed.0[0].request.clone())
                .await,
            Err(ruza::Error::Invalid(_)) | Err(ruza::Error::Conflict(_))
        ));
        let messages = runtime.messages(&parent.thread_id).await.unwrap();
        assert_eq!(
            messages
                .iter()
                .filter(|message| message.role == "background_result")
                .count(),
            1
        );
        let tasks = runtime
            .list_background_tasks(Some(&parent_id))
            .await
            .unwrap();
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].parent_run_id, parent_id);
        assert_eq!(tasks[0].parent_thread_id, parent.thread_id);
        assert_eq!(tasks[0].inbox_id.as_ref(), Some(&completed.0[0].id));
        assert_eq!(tasks[0].continuation_run_id, completed.0[0].run_id);
        assert_eq!(tasks[0].child_status, Some(RunStatus::Success));
        let child_id = tasks[0].task.run_id.as_ref().unwrap();
        assert_ne!(child_id, &parent_id);
        assert_ne!(Some(child_id), completed.0[0].run_id.as_ref());
        let runs = runtime.list_runs(None).await.unwrap();
        assert_eq!(runs.len(), 3, "one initial, one child and one continuation");
        assert!(
            runs.iter().all(|run| run.status == RunStatus::Success),
            "{runs:?}"
        );
        assert_eq!(
            runs.iter()
                .filter(|run| run.thread_id == parent.thread_id)
                .count(),
            2
        );
        let effects = fs::read_to_string(dir.join("effects")).unwrap();
        assert_eq!(effects.lines().count(), 1, "side effect was repeated");
        fs::write(
            dir.join("audit.json"),
            serde_json::to_vec(
                &json!({"runs":runs,"tasks":tasks,"inbox":completed.0,"effects":effects}),
            )
            .unwrap(),
        )
        .unwrap();
        runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    });
}

struct Worker(Child);
impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn spawn(dir: &Path, base: &str, stage: Option<&str>) -> Worker {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "background_worker", "--ignored", "--nocapture"])
        .env("BACKGROUND_DIR", dir)
        .env("BACKGROUND_BASE", base)
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    if let Some(stage) = stage {
        command
            .env("RUZA_TEST_BACKGROUND_BARRIER", dir)
            .env("RUZA_TEST_BACKGROUND_STAGE", stage);
    } else {
        command.env("BACKGROUND_RECOVER", "1");
    }
    Worker(command.spawn().unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn background_sigkill_windows_reopen_twice_without_duplicate_work_or_delivery() {
    for stage in [
        "launch_before",
        "launch_after",
        "child_after",
        "result_before",
        "delivery_after",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let audit_path = dir.path().join("http-requests");
        let router = Router::new().route(
            "/v1/messages",
            post(move |Json(body): Json<Value>| {
                let path = audit_path.clone();
                async move {
                    let messages = body["messages"].as_array().unwrap();
                    // The continuation includes prior messages or a structured result, never the initial request alone.
                    let initial = messages.len() == 1
                        && messages[0]["content"].to_string().contains("launch-marker");
                    let mut audit = OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(path)
                        .unwrap();
                    writeln!(audit, "{}", json!({"initial":initial,"messages":messages})).unwrap();
                    audit.sync_all().unwrap();
                    ([("content-type", "text/event-stream")], response(initial))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let mut first = spawn(dir.path(), &base, Some(stage));
        until_file(&dir.path().join("background-ready")).await;
        until_file(&dir.path().join("parent-id")).await;
        let db = sqlx::SqlitePool::connect_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(dir.path().join("db.sqlite"))
                .read_only(true),
        )
        .await
        .unwrap();
        let tasks: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM background_tasks")
            .fetch_one(&db)
            .await
            .unwrap();
        assert_eq!(tasks, i64::from(stage != "launch_before"), "{stage}");
        let inboxes: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM thread_inbox")
            .fetch_one(&db)
            .await
            .unwrap();
        assert_eq!(inboxes, i64::from(stage == "delivery_after"), "{stage}");
        if matches!(stage, "child_after" | "result_before" | "delivery_after") {
            let children: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM tasks WHERE run_id IS NOT NULL")
                    .fetch_one(&db)
                    .await
                    .unwrap();
            assert_eq!(children, 1, "{stage}");
        }
        db.close().await;
        first.0.kill().unwrap();
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(first.0.wait().unwrap().signal(), Some(9));
        let mut previous = None;
        for _ in 0..2 {
            let mut reopened = spawn(dir.path(), &base, None);
            let status = tokio::time::timeout(Duration::from_secs(40), async {
                loop {
                    if let Some(status) = reopened.0.try_wait().unwrap() {
                        break status;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            assert!(status.success(), "failed recovery at {stage}");
            let audit = fs::read(dir.path().join("audit.json")).unwrap();
            if let Some(previous) = &previous {
                assert_eq!(
                    &audit, previous,
                    "second open changed durable records at {stage}"
                );
            }
            previous = Some(audit);
        }
        let requests = fs::read_to_string(dir.path().join("http-requests")).unwrap();
        assert_eq!(
            requests.lines().count(),
            3,
            "one launch, parent finish and continuation: {stage}"
        );
        assert_eq!(
            requests
                .lines()
                .filter(|line| serde_json::from_str::<Value>(line).unwrap()["initial"] == true)
                .count(),
            1
        );
        server.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn in_flight_provider_and_tool_effect_remain_unknown_without_retry() {
    for mode in ["provider_unknown", "effect_unknown"] {
        eprintln!("checking unknown window: {mode}");
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("mode"), mode).unwrap();
        let fixture_dir = dir.path().to_path_buf();
        let router = Router::new().route(
            "/v1/messages",
            post(move |Json(body): Json<Value>| {
                let dir = fixture_dir.clone();
                async move {
                    let mut audit = OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(dir.join("http-requests"))
                        .unwrap();
                    writeln!(audit, "{body}").unwrap();
                    audit.sync_all().unwrap();
                    if mode == "provider_unknown" {
                        fs::write(dir.join("background-ready"), mode).unwrap();
                        std::future::pending::<()>().await;
                    }
                    ([("content-type", "text/event-stream")], response(true))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let mut first = spawn(dir.path(), &base, Some(mode));
        until_file(&dir.path().join("background-ready")).await;
        until_file(&dir.path().join("parent-id")).await;
        first.0.kill().unwrap();
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(first.0.wait().unwrap().signal(), Some(9));
        let mut previous = None;
        for _ in 0..2 {
            let mut reopened = spawn(dir.path(), &base, None);
            let status = tokio::time::timeout(Duration::from_secs(40), async {
                loop {
                    if let Some(status) = reopened.0.try_wait().unwrap() {
                        break status;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            assert!(status.success(), "unknown recovery failed: {mode}");
            let audit = fs::read(dir.path().join("audit.json")).unwrap();
            if let Some(previous) = &previous {
                assert_eq!(&audit, previous);
            }
            previous = Some(audit);
        }
        assert_eq!(
            fs::read_to_string(dir.path().join("http-requests"))
                .unwrap()
                .lines()
                .count(),
            1
        );
        server.abort();
    }
}
