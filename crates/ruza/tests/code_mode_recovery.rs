#![cfg(all(unix, feature = "test-hooks", feature = "code-mode"))]
//! SIGKILL windows use real processes, HTTP model transport, and a JavaScript VM.

#[path = "support/code_mode_fixture.rs"]
mod fixture;

use ruza::{AgentDefinition, Registry, RunStatus, Runtime, StartRun, Target, TargetKind};
use serde_json::{Value, json};
use sqlx::Row;
use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::Duration,
};

fn registry(dir: &Path, base: &str) -> Registry {
    let mut registry = Registry::new();
    registry.register_code_mode("execute_js", "1").unwrap();
    let directory = dir.to_path_buf();
    registry
        .register_async_tool::<Value, Value, _, _>("read", "4", false, move |context, input| {
            let directory = directory.clone();
            async move {
                // This file is test telemetry, not the behavior of the read-only tool.
                let mut log = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(directory.join("invocations"))?;
                writeln!(log, "{}", context.tool_call_id())?;
                log.sync_all()?;
                if input["value"] == 23 {
                    fs::write(directory.join("code-mode-ready"), "second_inflight")?;
                    std::future::pending::<()>().await;
                }
                Ok(input)
            }
        })
        .unwrap();
    registry.set_tool_read_only("read", "4", true).unwrap();
    registry
        .register_agent(
            AgentDefinition::new("programmer", "1", fixture::model(base))
                .with_tools(["execute_js", "read"]),
        )
        .unwrap();
    registry
}

async fn settled(runtime: &Runtime, id: &ruza::RunId) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if !matches!(run.status, RunStatus::Running | RunStatus::Waiting) {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[test]
#[ignore = "subprocess entry point for SIGKILL harness"]
fn code_mode_worker() {
    let Ok(dir) = std::env::var("CODE_MODE_DIR") else {
        return;
    };
    let dir = PathBuf::from(dir);
    let base = std::env::var("CODE_MODE_BASE").unwrap();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let runtime = Runtime::open(dir.join("db"), registry(&dir, &base))
            .await
            .unwrap();
        if std::env::var_os("CODE_MODE_RECOVER").is_none() {
            let thread = runtime.create_thread(None, None).await.unwrap();
            let request = StartRun::new(
                "program",
                thread.id,
                Target::new(TargetKind::Agent, "programmer"),
                json!("read once"),
            );
            fs::write(
                dir.join("request.json"),
                serde_json::to_vec(&request).unwrap(),
            )
            .unwrap();
            let run = runtime.start(request).await.unwrap();
            fs::write(dir.join("run-id"), run.id.as_str()).unwrap();
            std::future::pending::<()>().await;
        }
        let id = ruza::RunId::from(fs::read_to_string(dir.join("run-id")).unwrap());
        let run = settled(&runtime, &id).await;
        let stage = fs::read_to_string(dir.join("stage")).unwrap();
        let calls = runtime.list_code_mode_calls(&id, None).await.unwrap();
        assert_eq!(calls.len(), if stage == "second_inflight" { 2 } else { 1 });
        let expected = if stage == "child_started" {
            "outcome_unknown"
        } else {
            "completed"
        };
        assert_eq!(
            serde_json::to_value(&calls[0].status).unwrap(),
            json!(expected)
        );
        if stage == "second_inflight" {
            assert_eq!(
                serde_json::to_value(&calls[1].status).unwrap(),
                json!("outcome_unknown")
            );
            assert_eq!(calls[1].ordinal, 1);
            assert_eq!(calls[1].input, json!({"value":23}));
            assert!(calls[1].output.is_none());
        }
        assert_eq!(
            run.status,
            if stage == "outer_committed" {
                RunStatus::Success
            } else {
                RunStatus::OutcomeUnknown
            },
            "{run:?}"
        );
        let invocations = fs::read_to_string(dir.join("invocations")).unwrap_or_default();
        assert_eq!(
            invocations.lines().count(),
            if stage == "second_inflight" {
                2
            } else {
                usize::from(stage != "child_started")
            }
        );
        if stage != "child_started" {
            assert_eq!(calls[0].output, Some(json!({"value":17})));
        }
        let request: StartRun =
            serde_json::from_slice(&fs::read(dir.join("request.json")).unwrap()).unwrap();
        assert_eq!(runtime.start(request).await.unwrap().id, id);
        assert_eq!(runtime.list_runs(None).await.unwrap().len(), 1);
        let events = runtime.events(&id, 0, 1000).await.unwrap();
        assert_eq!(events.events.last().unwrap().seq, run.last_seq);
        fs::write(
            dir.join("audit.json"),
            serde_json::to_vec(
                &json!({"run":run,"calls":calls,"events":events,"invocations":invocations}),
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
        .args(["--exact", "code_mode_worker", "--ignored", "--nocapture"])
        .env("CODE_MODE_DIR", dir)
        .env("CODE_MODE_BASE", base)
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    if let Some(stage) = stage {
        command
            .env("RUZA_TEST_CODE_MODE_BARRIER", dir)
            .env("RUZA_TEST_CODE_MODE_STAGE", stage);
    } else {
        command.env("CODE_MODE_RECOVER", "1");
    }
    Worker(command.spawn().unwrap())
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sigkill_preserves_nested_results_without_replaying_the_program() {
    use std::os::unix::process::ExitStatusExt;
    for stage in [
        "child_started",
        "child_committed",
        "outer_committed",
        "second_inflight",
    ] {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("stage"), stage).unwrap();
        let code = if stage == "second_inflight" {
            "await tools.call('read', {value:17}); return await tools.call('read', {value:23});"
        } else {
            "return await tools.call('read', {value:17});"
        };
        let fixture = fixture::Fixture::start(code).await;
        let mut worker = spawn(dir.path(), &fixture.base, Some(stage));
        until_file(&dir.path().join("code-mode-ready")).await;
        until_file(&dir.path().join("run-id")).await;
        let db = sqlx::SqlitePool::connect_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(dir.path().join("db"))
                .read_only(true),
        )
        .await
        .unwrap();
        let outer = sqlx::query("SELECT id,status FROM calls")
            .fetch_all(&db)
            .await
            .unwrap();
        assert_eq!(outer.len(), 1);
        assert_eq!(
            outer[0].get::<String, _>("status"),
            if stage == "outer_committed" {
                "completed"
            } else {
                "started"
            }
        );
        let nested =
            sqlx::query("SELECT outer_call_id,status FROM code_mode_calls ORDER BY ordinal")
                .fetch_all(&db)
                .await
                .unwrap();
        assert_eq!(nested.len(), if stage == "second_inflight" { 2 } else { 1 });
        if stage == "second_inflight" {
            assert_eq!(nested[1].get::<String, _>("status"), "started");
        }
        assert_eq!(
            nested[0].get::<String, _>("outer_call_id"),
            outer[0].get::<String, _>("id")
        );
        assert_eq!(
            nested[0].get::<String, _>("status"),
            if stage == "child_started" {
                "started"
            } else {
                "completed"
            }
        );
        db.close().await;
        worker.0.kill().unwrap();
        assert_eq!(worker.0.wait().unwrap().signal(), Some(9));
        let mut previous = None;
        for _ in 0..2 {
            let mut reopened = spawn(dir.path(), &fixture.base, None);
            let exit = tokio::time::timeout(Duration::from_secs(35), async {
                loop {
                    if let Some(status) = reopened.0.try_wait().unwrap() {
                        break status;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            assert!(exit.success(), "recovery failed: {stage}");
            let audit = fs::read(dir.path().join("audit.json")).unwrap();
            if let Some(previous) = &previous {
                assert_eq!(
                    &audit, previous,
                    "second cold open changed records: {stage}"
                );
            }
            previous = Some(audit);
        }
        assert_eq!(
            fixture.requests.lock().unwrap().len(),
            if stage == "outer_committed" { 2 } else { 1 },
            "program was replayed: {stage}"
        );
    }
}
