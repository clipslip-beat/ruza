#![cfg(all(unix, feature = "test-hooks", feature = "code-mode"))]
//! Approval and write crash windows use real processes and QuickJS execution.

#[path = "support/code_mode_fixture.rs"]
mod fixture;

use ruza::{
    AgentDefinition, Registry, Resolution, RunStatus, Runtime, StartRun, Target, TargetKind,
};
use serde_json::{Value, json};
use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::Duration,
};

const PROGRAM: &str = "const before = await tools.call('read', {phase:'before'}); const written = await tools.call('write', {value:before.value+5}); const after = await tools.call('read', {phase:'after'}); return {before:before.value,written:written.value,after:after.value};";

fn registry(dir: &Path, base: &str) -> Registry {
    let mut registry = Registry::new();
    registry.register_code_mode("execute_js", "1").unwrap();
    for (name, approval) in [("read", false), ("write", true)] {
        let dir = dir.to_path_buf();
        registry
            .register_tool::<Value, Value, _>(name, "1", approval, move |context, input| {
                let mut log = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(dir.join("invocations"))?;
                writeln!(
                    log,
                    "{}",
                    json!({"tool":name,"id":context.tool_call_id(),"input":input})
                )?;
                log.sync_all()?;
                if name == "write" && !dir.join("approved-read").exists() {
                    fs::write(dir.join("value"), input["value"].to_string())?;
                }
                let value: u64 = fs::read_to_string(dir.join("value"))?.parse().unwrap();
                Ok(json!({"value":value}))
            })
            .unwrap();
    }
    registry.set_tool_read_only("read", "1", true).unwrap();
    if dir.join("approved-read").exists() {
        registry.set_tool_read_only("write", "1", true).unwrap();
    }
    registry
        .register_agent(
            AgentDefinition::new("programmer", "1", fixture::model(base)).with_tools([
                "execute_js",
                "read",
                "write",
            ]),
        )
        .unwrap();
    registry
}

async fn stable(runtime: &Runtime, id: &ruza::RunId) -> ruza::Run {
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

fn invocations(dir: &Path) -> Vec<Value> {
    fs::read_to_string(dir.join("invocations"))
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

async fn audit(runtime: &Runtime, dir: &Path, id: &ruza::RunId) -> Value {
    let run = stable(runtime, id).await;
    let calls = runtime.list_code_mode_calls(id, None).await.unwrap();
    let observed = invocations(dir);
    assert!(!calls.is_empty());
    for (ordinal, call) in calls.iter().enumerate() {
        assert_eq!(call.ordinal, ordinal as u64);
        assert_eq!(call.run_id, id);
        assert_eq!(call.outer_call_id, calls[0].outer_call_id);
        assert_eq!(call.id, format!("{}:code:{ordinal}", call.outer_call_id));
        assert_eq!(call.version.as_deref(), Some("1"));
    }
    for entry in &observed {
        let call = calls.iter().find(|call| call.id == entry["id"]).unwrap();
        assert_eq!(call.tool_id, entry["tool"]);
        assert_eq!(call.input, entry["input"]);
    }
    assert_eq!(
        observed
            .iter()
            .filter(|entry| entry["input"]["phase"] == "before")
            .count(),
        1
    );
    assert!(
        observed
            .iter()
            .filter(|entry| entry["tool"] == "write")
            .count()
            <= 1
    );
    assert_eq!(calls[0].output, Some(json!({"value":17})));
    let events = runtime.events(id, 0, 1000).await.unwrap();
    let approvals: Vec<_> = events
        .events
        .iter()
        .filter(|event| {
            event.event_type == "tool-call-approval" && event.payload["tool_call_id"] == calls[1].id
        })
        .collect();
    assert_eq!(
        approvals.len(),
        1,
        "nested approval must be published exactly once"
    );
    assert_eq!(approvals[0].payload["args"], json!({"value":22}));
    let budget = runtime.get_budget_usage(id).await.unwrap().unwrap();
    let request: StartRun =
        serde_json::from_slice(&fs::read(dir.join("request.json")).unwrap()).unwrap();
    assert_eq!(
        runtime
            .start_with_budget(
                request,
                ruza::options::BudgetSpec {
                    max_tool_attempts: Some(if dir.join("second-approval").exists() {
                        5
                    } else {
                        4
                    }),
                    ..Default::default()
                }
            )
            .await
            .unwrap()
            .id,
        id
    );
    assert_eq!(runtime.list_runs(None).await.unwrap().len(), 1);
    json!({"run":run,"calls":calls,"observed":observed,"budget":budget,"events":events})
}

#[test]
#[ignore = "subprocess entry point for SIGKILL harness"]
fn write_recovery_worker() {
    let Ok(dir) = std::env::var("WRITE_RECOVERY_DIR") else {
        return;
    };
    let dir = PathBuf::from(dir);
    let base = std::env::var("WRITE_RECOVERY_BASE").unwrap();
    let action = std::env::var("WRITE_RECOVERY_ACTION").unwrap();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        if action == "inspect-admin" {
            let runtime = Runtime::open_admin(dir.join("db")).await.unwrap();
            let id = ruza::RunId::from(fs::read_to_string(dir.join("run-id")).unwrap());
            let call = ruza::CallId::from(fs::read_to_string(dir.join("approval-id")).unwrap());
            let before = runtime.get_run(&id).await.unwrap();
            assert_eq!(before.status, RunStatus::Running);
            let calls = runtime.list_code_mode_calls(&id, None).await.unwrap();
            assert_eq!(calls.len(), 2);
            assert_eq!(calls[1].output, Some(json!({"value":902})));
            let events = runtime.events(&id, 0, 1000).await.unwrap();
            runtime
                .resolve(
                    &id,
                    &call,
                    Resolution::Completed {
                        output: json!({"value":902}),
                    },
                )
                .await
                .unwrap();
            let conflict = runtime
                .resolve(
                    &id,
                    &call,
                    Resolution::Completed {
                        output: json!({"value":903}),
                    },
                )
                .await
                .unwrap_err();
            assert!(matches!(conflict, ruza::Error::Conflict(_)));
            assert_eq!(
                serde_json::to_value(runtime.get_run(&id).await.unwrap()).unwrap(),
                serde_json::to_value(before).unwrap()
            );
            assert_eq!(
                serde_json::to_value(runtime.events(&id, 0, 1000).await.unwrap()).unwrap(),
                serde_json::to_value(events).unwrap()
            );
            let budget = runtime.get_budget_usage(&id).await.unwrap().unwrap();
            assert_eq!(budget.tool_attempts, 3);
            assert_eq!(budget.model_dispatches, 1);
            assert_eq!(invocations(&dir).len(), 2);
            runtime.shutdown(Duration::from_secs(5)).await.unwrap();
            return;
        }
        let runtime = Runtime::open(dir.join("db"), registry(&dir, &base))
            .await
            .unwrap();
        if action == "start" {
            let thread = runtime.create_thread(None, None).await.unwrap();
            let request = StartRun::new(
                "write-program",
                thread.id,
                Target::new(TargetKind::Agent, "programmer"),
                json!("read, write, verify"),
            );
            fs::write(
                dir.join("request.json"),
                serde_json::to_vec(&request).unwrap(),
            )
            .unwrap();
            let run = runtime
                .start_with_budget(
                    request,
                    ruza::options::BudgetSpec {
                        max_tool_attempts: Some(if dir.join("second-approval").exists() {
                            5
                        } else {
                            4
                        }),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            fs::write(dir.join("run-id"), run.id.as_str()).unwrap();
            let waiting = stable(&runtime, &run.id).await;
            assert_eq!(waiting.status, RunStatus::Suspended, "{waiting:?}");
            assert_eq!(waiting.pending_approvals.len(), 1);
            let approval = &waiting.pending_approvals[0];
            assert_eq!(approval.input, json!({"value":22}));
            fs::write(dir.join("approval-id"), approval.call_id.as_str()).unwrap();
            fs::write(dir.join("waiting-ready"), "ready").unwrap();
            std::future::pending::<()>().await;
        }
        let id = ruza::RunId::from(fs::read_to_string(dir.join("run-id")).unwrap());
        let call = match fs::read_to_string(dir.join("approval-id")) {
            Ok(call) => ruza::CallId::from(call),
            Err(_) => {
                let waiting = stable(&runtime, &id).await;
                let call = waiting.pending_approvals[0].call_id.clone();
                fs::write(dir.join("approval-id"), call.as_str()).unwrap();
                call
            }
        };
        if action == "approve" || action == "complete" {
            let decisions =
                futures::future::join_all((0..4).map(|_| runtime.approve_tool_call(&id, &call)))
                    .await;
            let approvals: Vec<_> = decisions.into_iter().map(Result::unwrap).collect();
            assert!(
                approvals
                    .iter()
                    .all(|approval| approval.id == approvals[0].id)
            );
        } else if action == "deny" {
            runtime
                .decline_tool_call(&id, &call, Some("not allowed".into()))
                .await
                .unwrap();
            runtime
                .decline_tool_call(&id, &call, Some("not allowed".into()))
                .await
                .unwrap();
        }
        if action == "resolve" || action == "resolve-repeat" {
            let resolution = || Resolution::Completed {
                output: json!({"value":902}),
            };
            if action == "resolve" {
                let unknown = stable(&runtime, &id).await;
                assert_eq!(unknown.status, RunStatus::OutcomeUnknown);
                assert_eq!(unknown.unknown_calls.len(), 1);
                assert_eq!(unknown.unknown_calls[0].call_id, call);
                assert_eq!(unknown.unknown_calls[0].tool_id, "write");
                assert_eq!(unknown.unknown_calls[0].definition_version, "1");
                assert_eq!(unknown.unknown_calls[0].input, json!({"value":22}));
            }
            let results = futures::future::join_all(
                (0..4).map(|_| runtime.resolve(&id, &call, resolution())),
            )
            .await;
            for result in results {
                result.unwrap();
            }
            let before = audit(&runtime, &dir, &id).await;
            runtime.resolve(&id, &call, resolution()).await.unwrap();
            let conflict = runtime
                .resolve(
                    &id,
                    &call,
                    Resolution::Completed {
                        output: json!({"value":903}),
                    },
                )
                .await
                .unwrap_err();
            assert!(matches!(conflict, ruza::Error::Conflict(_)), "{conflict:?}");
            assert_eq!(
                audit(&runtime, &dir, &id).await,
                before,
                "reconciliation replay changed durable state"
            );
        }
        let data = audit(&runtime, &dir, &id).await;
        if action == "complete" {
            assert_eq!(data["run"]["status"], "success");
            runtime.approve_tool_call(&id, &call).await.unwrap();
            assert_eq!(
                audit(&runtime, &dir, &id).await,
                data,
                "duplicate decision changed durable records or approval events"
            );
        }
        fs::write(dir.join("audit.json"), serde_json::to_vec(&data).unwrap()).unwrap();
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
fn spawn(dir: &Path, base: &str, action: &str, stage: Option<&str>) -> Worker {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args([
            "--exact",
            "write_recovery_worker",
            "--ignored",
            "--nocapture",
        ])
        .env("WRITE_RECOVERY_DIR", dir)
        .env("WRITE_RECOVERY_BASE", base)
        .env("WRITE_RECOVERY_ACTION", action)
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    if let Some(stage) = stage {
        command
            .env("RUZA_TEST_CODE_MODE_BARRIER", dir)
            .env("RUZA_TEST_CODE_MODE_STAGE", stage);
    }
    Worker(command.spawn().unwrap())
}
async fn until_file(path: &Path) {
    tokio::time::timeout(Duration::from_secs(35), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("missing {}", path.display()));
}
async fn finish(mut worker: Worker) {
    let status = tokio::time::timeout(Duration::from_secs(35), async {
        loop {
            if let Some(status) = worker.0.try_wait().unwrap() {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(status.success(), "worker failed: {status}");
}
fn kill(worker: &mut Worker) {
    use std::os::unix::process::ExitStatusExt;
    worker.0.kill().unwrap();
    assert_eq!(worker.0.wait().unwrap().signal(), Some(9));
}
async fn reopen_twice(dir: &Path, base: &str) -> Value {
    let mut previous = None;
    for _ in 0..2 {
        finish(spawn(dir, base, "inspect", None)).await;
        let data: Value =
            serde_json::from_slice(&fs::read(dir.join("audit.json")).unwrap()).unwrap();
        if let Some(previous) = &previous {
            assert_eq!(&data, previous, "second open changed durable records");
        }
        previous = Some(data);
    }
    previous.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn approvals_and_write_crash_windows_preserve_exactly_one_dispatch() {
    for stage in [
        "complete",
        "child_pending",
        "deny",
        "approval_committed",
        "child_started",
        "child_returned",
        "child_committed",
    ] {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("value"), "17").unwrap();
        let fixture = fixture::Fixture::start(PROGRAM).await;
        let mut initial = spawn(
            dir.path(),
            &fixture.base,
            "start",
            (stage == "child_pending").then_some("child_pending"),
        );
        until_file(&dir.path().join(if stage == "child_pending" {
            "code-mode-ready"
        } else {
            "waiting-ready"
        }))
        .await;
        until_file(&dir.path().join("run-id")).await;
        kill(&mut initial);
        let pending = reopen_twice(dir.path(), &fixture.base).await;
        assert_eq!(pending["run"]["status"], "suspended");
        assert_eq!(pending["calls"][1]["status"], "pending");
        assert_eq!(pending["budget"]["tool_attempts"], 2);
        assert_eq!(invocations(dir.path()).len(), 1);
        if stage == "complete" || stage == "deny" || stage == "child_pending" {
            finish(spawn(
                dir.path(),
                &fixture.base,
                if stage == "deny" { "deny" } else { "complete" },
                None,
            ))
            .await;
        } else {
            let mut approved = spawn(dir.path(), &fixture.base, "approve", Some(stage));
            until_file(&dir.path().join("code-mode-ready")).await;
            kill(&mut approved);
        }
        let result = reopen_twice(dir.path(), &fixture.base).await;
        let unknown = stage == "child_started" || stage == "child_returned";
        if unknown {
            assert_eq!(
                result["run"]["status"], "outcome_unknown",
                "{stage}: {result}"
            );
            assert_eq!(result["calls"][1]["status"], "outcome_unknown");
            assert_eq!(result["budget"]["tool_attempts"], 3);
            assert_eq!(
                invocations(dir.path()).len(),
                if stage == "child_started" { 1 } else { 2 }
            );
            assert_eq!(fixture.requests.lock().unwrap().len(), 1);
        } else if stage == "deny" {
            assert_eq!(result["calls"][1]["status"], "denied");
            assert_eq!(invocations(dir.path()).len(), 1);
            assert_eq!(result["budget"]["tool_attempts"], 2);
        } else {
            assert_eq!(result["run"]["status"], "success", "{stage}: {result}");
            assert_eq!(result["calls"].as_array().unwrap().len(), 3);
            assert_eq!(result["calls"][1]["output"], json!({"value":22}));
            assert_eq!(result["calls"][2]["output"], json!({"value":22}));
            assert_eq!(result["budget"]["tool_attempts"], 4);
            assert_eq!(invocations(dir.path()).len(), 3);
            {
                let requests = fixture.requests.lock().unwrap();
                assert_eq!(requests.len(), 2);
                let result = requests[1]["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .flat_map(|message| message["content"].as_array().into_iter().flatten())
                    .find(|block| block["type"] == "tool_result")
                    .unwrap();
                assert_eq!(result["tool_use_id"], "generated-program");
                let summary = result["content"]
                    .as_str()
                    .or_else(|| result["content"][0]["text"].as_str())
                    .unwrap();
                assert_eq!(
                    serde_json::from_str::<Value>(summary).unwrap(),
                    json!({"before":17,"written":22,"after":22})
                );
            }
            finish(spawn(dir.path(), &fixture.base, "complete", None)).await;
            assert_eq!(invocations(dir.path()).len(), 3);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reconciled_write_survives_commit_windows_without_redispatch() {
    for stage in [
        "resolve",
        "resolve_before_commit",
        "resolve_committed",
        "next_approval",
        "approved_read",
    ] {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("value"), "17").unwrap();
        if stage == "approved_read" {
            fs::write(dir.path().join("approved-read"), "yes").unwrap();
        }
        let program = if stage == "next_approval" {
            fs::write(dir.path().join("second-approval"), "yes").unwrap();
            "const before = await tools.call('read', {phase:'before'}); const written = await tools.call('write', {value:before.value+5}); const after = await tools.call('read', {phase:'after'}); await tools.call('write', {value:written.value+after.value}); return written;"
        } else {
            PROGRAM
        };
        let actual_value = if stage == "approved_read" { 17 } else { 22 };
        let fixture = fixture::Fixture::start(program).await;
        let mut initial = spawn(dir.path(), &fixture.base, "start", None);
        until_file(&dir.path().join("waiting-ready")).await;
        kill(&mut initial);
        let mut writing = spawn(dir.path(), &fixture.base, "approve", Some("child_returned"));
        until_file(&dir.path().join("code-mode-ready")).await;
        kill(&mut writing);
        fs::remove_file(dir.path().join("code-mode-ready")).unwrap();
        let unknown = reopen_twice(dir.path(), &fixture.base).await;
        assert_eq!(unknown["run"]["status"], "outcome_unknown");
        assert_eq!(
            unknown["run"]["unknown_calls"][0]["call_id"],
            unknown["calls"][1]["id"]
        );
        assert_eq!(unknown["budget"]["tool_attempts"], 3);
        assert_eq!(unknown["budget"]["model_dispatches"], 1);
        assert_eq!(invocations(dir.path()).len(), 2);
        assert_eq!(
            fs::read_to_string(dir.path().join("value")).unwrap(),
            actual_value.to_string()
        );
        assert_eq!(fixture.requests.lock().unwrap().len(), 1);
        if stage.starts_with("resolve_") {
            let mut resolving = spawn(dir.path(), &fixture.base, "resolve", Some(stage));
            until_file(&dir.path().join("code-mode-ready")).await;
            kill(&mut resolving);
            if stage == "resolve_committed" {
                finish(spawn(dir.path(), &fixture.base, "inspect-admin", None)).await;
                assert_eq!(fixture.requests.lock().unwrap().len(), 1);
                assert_eq!(invocations(dir.path()).len(), 2);
            }
            let recovered = reopen_twice(dir.path(), &fixture.base).await;
            if stage == "resolve_before_commit" {
                assert_eq!(
                    recovered, unknown,
                    "uncommitted reconciliation must roll back"
                );
                finish(spawn(dir.path(), &fixture.base, "resolve", None)).await;
            } else {
                assert_eq!(recovered["run"]["status"], "success");
            }
        } else {
            finish(spawn(dir.path(), &fixture.base, "resolve", None)).await;
        }
        let result = reopen_twice(dir.path(), &fixture.base).await;
        assert_eq!(result["calls"][1]["output"], json!({"value":902}));
        assert_eq!(
            result["events"]["events"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|event| {
                    if event["payload"]["reconciled"] != true {
                        return false;
                    }
                    assert_eq!(event["type"], "ruza-script-call-reconciled");
                    assert!(event["payload"].get("output").is_none());
                    assert!(event["payload"].get("error").is_none());
                    true
                })
                .count(),
            1
        );
        assert_eq!(result["calls"][2]["output"], json!({"value":actual_value}));
        assert_eq!(result["budget"]["tool_attempts"], 4);
        assert_eq!(invocations(dir.path()).len(), 3);
        if stage == "next_approval" {
            assert_eq!(result["budget"]["model_dispatches"], 1);
            assert_eq!(result["run"]["status"], "suspended");
            assert_eq!(
                result["run"]["pending_approvals"].as_array().unwrap().len(),
                1
            );
            assert_eq!(
                result["run"]["pending_approvals"][0]["call_id"],
                result["calls"][3]["id"]
            );
            assert_eq!(result["calls"][3]["input"], json!({"value":924}));
            assert_eq!(result["calls"][3]["status"], "pending");
            assert_eq!(fixture.requests.lock().unwrap().len(), 1);
        } else {
            assert_eq!(result["run"]["status"], "success");
            let requests = fixture.requests.lock().unwrap();
            assert_eq!(result["budget"]["model_dispatches"], 2);
            assert_eq!(requests.len(), 2);
            let output = requests[1]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .flat_map(|message| message["content"].as_array().into_iter().flatten())
                .find(|block| block["type"] == "tool_result")
                .unwrap();
            let summary = output["content"]
                .as_str()
                .or_else(|| output["content"][0]["text"].as_str())
                .unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(summary).unwrap(),
                json!({"before":17,"written":902,"after":actual_value})
            );
        }
        finish(spawn(dir.path(), &fixture.base, "resolve-repeat", None)).await;
        assert_eq!(reopen_twice(dir.path(), &fixture.base).await, result);
        assert_eq!(invocations(dir.path()).len(), 3);
    }
}
