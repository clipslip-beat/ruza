#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::{
    Registry, RunStatus, Runtime, StartRun, Target, TargetKind, TypedStep, Workflow, WorkflowNode,
};
use serde_json::json;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

async fn until(runtime: &Runtime, id: &ruza::RunId, wanted: RunStatus) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == wanted {
                return run;
            }
            assert!(
                !matches!(
                    run.status,
                    RunStatus::Failed | RunStatus::Success | RunStatus::OutcomeUnknown
                ),
                "wrong terminal status: {run:?}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap()
}

async fn start(runtime: &Runtime) -> ruza::Run {
    let thread = runtime.create_thread(None, None).await.unwrap();
    runtime
        .start(StartRun::new(
            "start",
            thread.id,
            Target::new(TargetKind::Workflow, "state"),
            json!(5),
        ))
        .await
        .unwrap()
}

#[tokio::test]
async fn parallel_cas_conflict_never_replays_either_side_effect() {
    let calls = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let observed = calls.clone();
    let step =
        TypedStep::<i64, i64>::with_state::<i64, _, _>("race", "1", move |mut context, input| {
            let calls = observed.clone();
            let barrier = barrier.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                assert_eq!(context.state().revision, 0);
                context.set_state(0, context.state().value + input)?;
                barrier.wait().await;
                Ok(input)
            }
        })
        .unwrap();
    let mut registry = Registry::new();
    registry.register_step(&step).unwrap();
    registry
        .register_workflow(
            Workflow::new(
                "state",
                "1",
                WorkflowNode::Parallel {
                    id: "root".into(),
                    branches: vec![step.node("left"), step.node("right")],
                    max_concurrency: 2,
                },
            )
            .with_state(0_i64)
            .unwrap(),
        )
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let runtime = Runtime::open(&path, registry.clone()).await.unwrap();
    let run = start(&runtime).await;
    let failed = until(&runtime, &run.id, RunStatus::Failed).await;
    assert_eq!(
        failed.error.unwrap().code.as_str(),
        "workflow_state_conflict"
    );
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;
    let runtime = Runtime::open(&path, registry).await.unwrap();
    assert_eq!(
        runtime.get_run(&run.id).await.unwrap().status,
        RunStatus::Failed
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", path.display()))
        .await
        .unwrap();
    let state: (i64, String) = sqlx::query_as("SELECT revision,value FROM workflow_states")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(state, (1, "5".into()));
    let attempts: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tool_attempts")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(attempts, 2);
    let results: Vec<(String, String)> = sqlx::query_as("SELECT status,output FROM calls")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(results, vec![("completed".into(), "5".into()); 2]);
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn nested_scopes_and_committed_state_survive_reopen_without_reexecuting_steps() {
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let prepare = TypedStep::<i64, Vec<i64>>::with_state::<i64, _, _>(
        "prepare",
        "1",
        move |mut context, input| {
            let calls = observed.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                assert_eq!(context.state().value, 10);
                context.set_state(0, 10 + input)?;
                Ok(vec![1, 2])
            }
        },
    )
    .unwrap();
    let observed = calls.clone();
    let child =
        TypedStep::<i64, i64>::with_state::<i64, _, _>("child", "1", move |mut context, input| {
            let calls = observed.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                assert_eq!(context.state().value, 100);
                assert_eq!(context.state().revision, 0);
                context.set_state(0, 100 + input)?;
                Ok(100 + input)
            }
        })
        .unwrap();
    let read =
        TypedStep::<i64, i64>::with_state::<i64, _, _>("read", "1", |context, _| async move {
            assert_eq!(context.state().revision, 1);
            Ok(context.state().value)
        })
        .unwrap();
    let mut registry = Registry::new();
    registry.register_step(&prepare).unwrap();
    registry.register_step(&child).unwrap();
    registry.register_step(&read).unwrap();
    registry
        .register_workflow(
            Workflow::new("child", "1", child.node("child-root"))
                .with_state(100_i64)
                .unwrap(),
        )
        .unwrap();
    registry
        .register_workflow(
            Workflow::new(
                "state",
                "1",
                WorkflowNode::sequence(
                    "root",
                    vec![
                        prepare.node("prepare"),
                        WorkflowNode::for_each(
                            "each",
                            WorkflowNode::Workflow {
                                id: "nested".into(),
                                workflow_id: "child".into(),
                                version: "1".into(),
                            },
                            2,
                        ),
                        WorkflowNode::wait_input::<i64>("pause", "continue"),
                        read.node("read"),
                    ],
                ),
            )
            .with_state(10_i64)
            .unwrap(),
        )
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let runtime = Runtime::open(&path, registry.clone()).await.unwrap();
    let run = start(&runtime).await;
    until(&runtime, &run.id, RunStatus::Suspended).await;
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;
    let runtime = Runtime::open(&path, registry).await.unwrap();
    let wait = runtime.waits(&run.id, true).await.unwrap().remove(0);
    runtime
        .resume(
            &run.id,
            ruza::ResumeRequest::from_data("resume", 0_i64)
                .unwrap()
                .with_node_instance_id(&wait.node_instance_id),
        )
        .await
        .unwrap();
    assert_eq!(
        until(&runtime, &run.id, RunStatus::Success).await.output,
        Some(json!(15))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", path.display()))
        .await
        .unwrap();
    let states: Vec<(i64, String)> =
        sqlx::query_as("SELECT revision,value FROM workflow_states ORDER BY value")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        states,
        vec![(1, "101".into()), (1, "102".into()), (1, "15".into())]
    );
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

fn crash_registry(dir: &std::path::Path, mode: &str) -> Registry {
    let dir = dir.to_owned();
    let mode = mode.to_owned();
    let step =
        TypedStep::<i64, i64>::with_state::<i64, _, _>("effect", "1", move |mut context, input| {
            let dir = dir.clone();
            let mode = mode.clone();
            async move {
                if mode == "before" {
                    std::fs::write(dir.join("barrier"), "started").unwrap();
                    std::future::pending::<()>().await;
                }
                use std::io::Write;
                let mut effect = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(dir.join("effect"))
                    .unwrap();
                writeln!(effect, "once").unwrap();
                effect.sync_all().unwrap();
                context.set_state(0, input)?;
                if mode == "after" {
                    std::fs::write(dir.join("barrier"), "effect").unwrap();
                    std::future::pending::<()>().await;
                }
                Ok(input)
            }
        })
        .unwrap()
        .with_approval(true);
    let mut registry = Registry::new();
    registry.register_step(&step).unwrap();
    registry
        .register_workflow(
            Workflow::new("state", "1", step.node("root"))
                .with_state(0_i64)
                .unwrap(),
        )
        .unwrap();
    registry
}

#[test]
#[ignore = "started by the parent test and SIGKILLed at a durable boundary"]
fn workflow_state_process_child() {
    let Some(dir) = std::env::var_os("RUZA_STATE_DIR") else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    let action = std::env::var("RUZA_STATE_ACTION").unwrap();
    let mode = std::env::var("RUZA_STATE_MODE").unwrap();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let runtime = Runtime::open(dir.join("db.sqlite"), crash_registry(&dir, &mode))
            .await
            .unwrap();
        if action == "prepare" {
            let run = start(&runtime).await;
            let pending = until(&runtime, &run.id, RunStatus::Suspended).await;
            std::fs::write(
                dir.join("ids"),
                serde_json::to_vec(
                    &json!({"run":run.id,"call":pending.pending_approvals[0].call_id}),
                )
                .unwrap(),
            )
            .unwrap();
        } else {
            let ids: serde_json::Value =
                serde_json::from_slice(&std::fs::read(dir.join("ids")).unwrap()).unwrap();
            let run = &ruza::RunId::from(ids["run"].as_str().unwrap());
            if action == "approve" {
                runtime
                    .approve_tool_call(run, &ids["call"].as_str().unwrap().into())
                    .await
                    .unwrap();
                std::future::pending::<()>().await;
            } else {
                let wanted = if mode == "commit" {
                    RunStatus::Success
                } else {
                    RunStatus::OutcomeUnknown
                };
                until(&runtime, run, wanted).await;
                if mode != "commit" {
                    assert!(matches!(
                        runtime
                            .resolve(
                                run,
                                &ids["call"].as_str().unwrap().into(),
                                ruza::Resolution::Completed { output: json!(5) }
                            )
                            .await,
                        Err(ruza::Error::Conflict(_))
                    ));
                    assert_eq!(
                        runtime.get_run(run).await.unwrap().status,
                        RunStatus::OutcomeUnknown
                    );
                }
                let pool = sqlx::SqlitePool::connect(&format!(
                    "sqlite://{}",
                    dir.join("db.sqlite").display()
                ))
                .await
                .unwrap();
                let state: (i64, String) =
                    sqlx::query_as("SELECT revision,value FROM workflow_states")
                        .fetch_one(&pool)
                        .await
                        .unwrap();
                assert_eq!(
                    state,
                    if mode == "commit" {
                        (1, "5".into())
                    } else {
                        (0, "0".into())
                    }
                );
                let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tool_attempts")
                    .fetch_one(&pool)
                    .await
                    .unwrap();
                assert_eq!(count, 1);
            }
        }
        runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    });
}

struct Process(std::process::Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn spawn(dir: &std::path::Path, action: &str, mode: &str) -> Process {
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command
        .args([
            "--exact",
            "workflow_state_process_child",
            "--ignored",
            "--nocapture",
        ])
        .env("RUZA_STATE_DIR", dir)
        .env("RUZA_STATE_ACTION", action)
        .env("RUZA_STATE_MODE", mode)
        .env_remove("RUZA_TEST_COMMIT_BARRIER")
        .stdin(std::process::Stdio::null());
    if mode == "commit" && action == "approve" {
        command.env("RUZA_TEST_COMMIT_BARRIER", dir);
    }
    Process(command.spawn().unwrap())
}
fn finish(mut child: Process) {
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            assert!(status.success());
            return;
        }
        assert!(std::time::Instant::now() < deadline, "subprocess timed out");
        std::thread::sleep(Duration::from_millis(10));
    }
}
#[test]
fn state_and_tool_results_remain_atomic_across_real_process_crashes() {
    let mut modes = vec!["before", "after"];
    if cfg!(feature = "test-hooks") {
        modes.push("commit");
    }
    for mode in modes {
        let dir = tempfile::tempdir().unwrap();
        finish(spawn(dir.path(), "prepare", "normal"));
        let mut child = spawn(dir.path(), "approve", mode);
        let marker = if mode == "commit" {
            "commit-ready"
        } else {
            "barrier"
        };
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while !dir.path().join(marker).exists() {
            assert!(
                child.0.try_wait().unwrap().is_none(),
                "subprocess exited prematurely"
            );
            assert!(
                std::time::Instant::now() < deadline,
                "crash sync point timed out"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        child.0.kill().unwrap();
        child.0.wait().unwrap();
        finish(spawn(dir.path(), "verify", mode));
        finish(spawn(dir.path(), "verify", mode));
        if mode == "before" {
            assert!(!dir.path().join("effect").exists());
        } else {
            assert_eq!(
                std::fs::read_to_string(dir.path().join("effect")).unwrap(),
                "once\n"
            );
        }
    }
}
