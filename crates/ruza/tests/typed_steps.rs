#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::{
    Error, Registry, RetryPolicy, RunStatus, Runtime, StartRun, Target, TargetKind, TypedStep,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    path::Path,
    process::{Child, Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

#[derive(Deserialize, JsonSchema)]
struct Input {
    value: i64,
}

#[derive(Serialize, JsonSchema)]
struct Output {
    total: i64,
    label: String,
}

async fn start(runtime: &Runtime, input: Value, version: Option<&str>) -> ruza::Run {
    let thread = runtime.create_thread(None, None).await.unwrap();
    runtime
        .start(StartRun {
            request_id: "typed-request".into(),
            thread_id: thread.id,
            target: Target {
                kind: TargetKind::Workflow,
                id: "typed".into(),
                version: version.map(str::to_owned),
            },
            input,
            retrieval_refs: vec![],
            context_window: Default::default(),
            request_context: json!({"tenant":"host"}),
        })
        .await
        .unwrap()
}

async fn until(runtime: &Runtime, id: &ruza::RunId, status: RunStatus) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == status {
                return run;
            }
            assert!(
                !matches!(
                    run.status,
                    RunStatus::Success
                        | RunStatus::Failed
                        | RunStatus::Canceled
                        | RunStatus::OutcomeUnknown
                ),
                "run entered wrong terminal status: {run:?}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("timed out waiting for run status")
}

#[tokio::test]
async fn typed_chain_executes_closures_and_maps_output_through_persisted_nodes() {
    let mut registry = Registry::new();
    let extract = TypedStep::<Input, i64>::new("extract", "1", |context, input| {
        assert_eq!(context.request_context()["tenant"], "host");
        assert_eq!(context.workflow_id(), Some("typed"));
        Ok(input.value)
    })
    .unwrap();
    let double = TypedStep::<i64, i64>::new_async("double", "1", |_, input| async move {
        tokio::task::yield_now().await;
        Ok(input * 2)
    })
    .unwrap();
    let format = TypedStep::<i64, Output>::new("format", "1", |_, input| {
        Ok(Output {
            total: input,
            label: format!("value={input}"),
        })
    })
    .unwrap();
    assert_eq!(extract.id(), "extract");
    assert_eq!(extract.version(), "1");
    assert_eq!(
        extract.input_schema()["properties"]["value"]["type"],
        "integer"
    );
    assert_eq!(
        format.output_schema()["properties"]["total"]["type"],
        "integer"
    );
    registry.register_step(&extract).unwrap();
    registry.register_step(&double).unwrap();
    registry.register_step(&format).unwrap();
    registry
        .register_workflow(
            extract
                .chain("read")
                .then("compute", &double)
                .map("shape", &format)
                .finish("typed", "1")
                .unwrap(),
        )
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("workspace.sqlite");
    let runtime = Runtime::open(&db, registry).await.unwrap();
    let run = start(&runtime, json!({"value":21}), None).await;
    let completed = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(
        completed.output,
        Some(json!({"total":42,"label":"value=42"}))
    );
    let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", db.display()))
        .await
        .unwrap();
    let statuses: Vec<String> =
        sqlx::query_scalar("SELECT status FROM tool_attempts ORDER BY call_id")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(statuses, vec!["completed"; 3]);
    assert_eq!(runtime.nodes(&run.id).await.unwrap().len(), 4);
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[test]
fn typed_steps_require_identity_version_and_unique_node_ids() {
    assert!(TypedStep::<i64, i64>::new(" ", "1", |_, value| Ok(value)).is_err());
    assert!(TypedStep::<i64, i64>::new("step", "", |_, value| Ok(value)).is_err());
    let step = TypedStep::<i64, i64>::new("step", "1", |_, value| Ok(value)).unwrap();
    let mut registry = Registry::new();
    registry.register_step(&step).unwrap();
    assert!(matches!(
        registry.register_step(&step),
        Err(Error::Conflict(_))
    ));
    assert!(
        step.chain("same")
            .then("same", &step)
            .finish("typed", "1")
            .is_err()
    );
    assert!(
        step.clone()
            .with_retry(RetryPolicy {
                max_attempts: 0,
                ..Default::default()
            })
            .is_err()
    );
}

#[test]
fn typed_step_business_metadata_reaches_catalog_and_keeps_default_snapshots() {
    let original = TypedStep::<i64, i64>::new("original", "1", |_, value| Ok(value)).unwrap();
    let titled = TypedStep::<i64, i64>::new("publish", "1", |_, value| Ok(value))
        .unwrap()
        .with_title("publish quote")
        .with_description("save confirmed quote after approval")
        .with_approval(true);
    let mut registry = Registry::new();
    registry.register_step(&original).unwrap();
    registry.register_step(&titled.clone()).unwrap();
    let tools = registry.catalog().tools;
    let published = tools.iter().find(|tool| tool.title.is_some()).unwrap();
    assert_eq!(published.title.as_deref(), Some("publish quote"));
    assert_eq!(published.description, "save confirmed quote after approval");
    assert_eq!(published.require_approval, Some(true));
    let unchanged = tools.iter().find(|tool| tool.title.is_none()).unwrap();
    let encoded = serde_json::to_value(unchanged).unwrap();
    assert!(encoded.get("title").is_none());
    assert_eq!(encoded["description"], "");
}

fn review_registry(computed: Arc<AtomicUsize>, confirmed: Arc<AtomicUsize>) -> Registry {
    let compute = TypedStep::<i64, i64>::new_async("compute", "1", move |_, value| {
        let computed = computed.clone();
        async move {
            computed.fetch_add(1, Ordering::SeqCst);
            tokio::task::yield_now().await;
            Ok(value * 2)
        }
    })
    .unwrap();
    let total =
        TypedStep::<Vec<i64>, i64>::new("total", "1", |_, values| Ok(values.into_iter().sum()))
            .unwrap();
    let confirm = TypedStep::<i64, i64>::new("confirm", "1", move |context, value| {
        assert_eq!(context.workflow_id(), Some("confirmation"));
        confirmed.fetch_add(1, Ordering::SeqCst);
        Ok(value)
    })
    .unwrap()
    .with_title("confirm total")
    .with_approval(true);
    let mut registry = Registry::new();
    registry.register_step(&compute).unwrap();
    registry.register_step(&total).unwrap();
    registry.register_step(&confirm).unwrap();
    registry
        .register_workflow(
            total
                .chain("total")
                .then("confirm", &confirm)
                .finish("confirmation", "1")
                .unwrap(),
        )
        .unwrap();
    registry
        .register_workflow(ruza::Workflow::new(
            "typed",
            "1",
            ruza::WorkflowNode::sequence(
                "root",
                vec![
                    ruza::WorkflowNode::wait_input::<Vec<i64>>("input", "enter list to compute"),
                    ruza::WorkflowNode::for_each("each", compute.node("compute"), 2),
                    ruza::WorkflowNode::Workflow {
                        id: "review".into(),
                        workflow_id: "confirmation".into(),
                        version: "1".into(),
                    },
                ],
            ),
        ))
        .unwrap();
    registry
}

#[tokio::test]
async fn typed_input_parallel_and_nested_approval_resume_without_repeating_business_steps() {
    let computed = Arc::new(AtomicUsize::new(0));
    let confirmed = Arc::new(AtomicUsize::new(0));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workspace.sqlite");
    let runtime = Runtime::open(&path, review_registry(computed.clone(), confirmed.clone()))
        .await
        .unwrap();
    let run = start(&runtime, json!(null), Some("1")).await;
    until(&runtime, &run.id, RunStatus::Suspended).await;
    let wait = runtime.waits(&run.id, true).await.unwrap().remove(0);
    let input = ruza::ResumeRequest::from_data("input-1", vec![1, 2, 3])
        .unwrap()
        .with_node_instance_id(&wait.node_instance_id);
    runtime.resume(&run.id, input.clone()).await.unwrap();
    let pending = until(&runtime, &run.id, RunStatus::Suspended).await;
    assert_eq!(pending.pending_approvals.len(), 1);
    let approval = &pending.pending_approvals[0];
    assert_eq!(approval.input, json!(12));
    assert_eq!(computed.load(Ordering::SeqCst), 3);
    assert_eq!(confirmed.load(Ordering::SeqCst), 0);
    let suspension = &pending.suspend_payload.as_ref().unwrap().suspensions[0];
    assert_eq!(suspension.node_path, ["root", "review", "root", "confirm"]);
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;

    let runtime = Runtime::open(&path, review_registry(computed.clone(), confirmed.clone()))
        .await
        .unwrap();
    let reopened = runtime.get_run(&run.id).await.unwrap();
    assert_eq!(reopened.pending_approvals[0].call_id, approval.call_id);
    runtime.resume(&run.id, input).await.unwrap();
    runtime
        .approve_tool_call(&run.id, &approval.call_id)
        .await
        .unwrap();
    let completed = until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(completed.output, Some(json!(12)));
    runtime
        .approve_tool_call(&run.id, &approval.call_id)
        .await
        .unwrap();
    assert_eq!(
        runtime.get_run(&run.id).await.unwrap().last_seq,
        completed.last_seq
    );
    assert_eq!(computed.load(Ordering::SeqCst), 3);
    assert_eq!(confirmed.load(Ordering::SeqCst), 1);
    let nodes = runtime.nodes(&run.id).await.unwrap();
    let mut iterations = nodes
        .iter()
        .filter(|node| node.key.node_path == ["root", "each", "compute"])
        .map(|node| node.key.iteration_path.clone())
        .collect::<Vec<_>>();
    iterations.sort();
    assert_eq!(iterations, vec![vec![0], vec![1], vec![2]]);
    assert!(
        nodes
            .iter()
            .all(|node| node.status == ruza::NodeStatus::Success)
    );
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn input_schema_rejection_never_enters_closure_or_started_attempt() {
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let step = TypedStep::<Input, i64>::new("read", "1", move |_, input| {
        observed.fetch_add(1, Ordering::SeqCst);
        Ok(input.value)
    })
    .unwrap();
    let mut registry = Registry::new();
    registry.register_step(&step).unwrap();
    registry
        .register_workflow(step.chain("read").finish("typed", "1").unwrap())
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("workspace.sqlite");
    let runtime = Runtime::open(&db, registry).await.unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let result = runtime
        .start(StartRun {
            request_id: "invalid-schema".into(),
            thread_id: thread.id,
            target: Target {
                kind: TargetKind::Workflow,
                id: "typed".into(),
                version: None,
            },
            input: json!({"value":"wrong"}),
            retrieval_refs: vec![],
            context_window: Default::default(),
            request_context: json!({}),
        })
        .await;
    assert!(matches!(result, Err(Error::Invalid(_))));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", db.display()))
        .await
        .unwrap();
    let attempts: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tool_attempts")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(attempts, 0);
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

#[tokio::test]
async fn workflow_rejects_frozen_request_context_before_approval_or_started() {
    for require_approval in [false, true] {
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let mut registry = Registry::new();
        let definition = serde_json::from_value(json!({
            "id":"guarded", "version":"1", "input_schema":{"type":"integer"},
            "output_schema":{"type":"integer"}, "require_approval":require_approval,
            "request_context_schema":{
                "type":"object", "required":["scope"],
                "properties":{"scope":{"type":"string"}}
            }
        }))
        .unwrap();
        registry
            .register_dynamic_tool(definition, move |_, input| {
                let observed = observed.clone();
                async move {
                    observed.fetch_add(1, Ordering::SeqCst);
                    Ok(input)
                }
            })
            .unwrap();
        registry
            .register_workflow(ruza::Workflow::new(
                "typed",
                "1",
                ruza::WorkflowNode::tool("guarded", "guarded"),
            ))
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("workspace.sqlite");
        let runtime = Runtime::open(&db, registry).await.unwrap();
        let run = start(&runtime, json!(3), None).await;
        let failed = until(&runtime, &run.id, RunStatus::Failed).await;
        assert!(failed.pending_approvals.is_empty());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", db.display()))
            .await
            .unwrap();
        let attempts: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tool_attempts")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(attempts, 0);
        let events = runtime.events(&run.id, 0, 100).await.unwrap();
        assert!(!serde_json::to_string(&events).unwrap().contains("host"));
        runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    }
}

#[tokio::test]
async fn known_failure_retries_but_unconfirmed_output_and_timeout_do_not() {
    for mode in ["known", "error", "output", "timeout"] {
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let step = TypedStep::<i64, f64>::new_async("compute", "1", move |_, input| {
            let observed = observed.clone();
            async move {
                let attempt = observed.fetch_add(1, Ordering::SeqCst);
                match mode {
                    "known" if attempt == 0 => Err(Error::KnownToolFailure {
                        code: ruza::ErrorCode::ToolFailure,
                        message: "no side effect produced yet".into(),
                        retryable: true,
                    }),
                    "error" => Err(Error::Internal("side effect could not be confirmed".into())),
                    "output" => Ok(f64::NAN),
                    "timeout" => std::future::pending().await,
                    _ => Ok(input as f64),
                }
            }
        })
        .unwrap()
        .with_retry(RetryPolicy::new(3, 1).with_timeout_ms(100))
        .unwrap();
        let mut registry = Registry::new();
        registry.register_step(&step).unwrap();
        registry
            .register_workflow(step.chain("compute").finish("typed", "1").unwrap())
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
            .await
            .unwrap();
        let run = start(&runtime, json!(21), None).await;
        let expected = if mode == "known" {
            RunStatus::Success
        } else {
            RunStatus::OutcomeUnknown
        };
        let result = until(&runtime, &run.id, expected).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            if mode == "known" { 2 } else { 1 }
        );
        if mode == "known" {
            assert_eq!(result.output, Some(json!(21.0)));
        }
        runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    }
}

fn version_registry(old: Arc<AtomicUsize>, new: Arc<AtomicUsize>) -> Registry {
    let old = TypedStep::<i64, i64>::new("same-step", "1", move |_, input| {
        old.fetch_add(1, Ordering::SeqCst);
        Ok(input + 1)
    })
    .unwrap()
    .with_approval(true);
    let new = TypedStep::<i64, i64>::new("same-step", "2", move |_, input| {
        new.fetch_add(1, Ordering::SeqCst);
        Ok(input + 100)
    })
    .unwrap()
    .with_approval(true);
    let mut registry = Registry::new();
    registry.register_step(&old).unwrap();
    registry.register_step(&new).unwrap();
    registry
        .register_workflow(old.chain("compute").finish("typed", "1").unwrap())
        .unwrap();
    registry
        .register_workflow(new.chain("compute").finish("typed", "2").unwrap())
        .unwrap();
    registry
}

#[tokio::test]
async fn precise_step_version_survives_approval_reopen_and_other_version_registration() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("workspace.sqlite");
    let old = Arc::new(AtomicUsize::new(0));
    let new = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(&db, version_registry(old.clone(), new.clone()))
        .await
        .unwrap();
    let run = start(&runtime, json!(21), Some("1")).await;
    let pending = until(&runtime, &run.id, RunStatus::Suspended).await;
    assert_eq!(pending.pending_approvals[0].definition_version, "1");
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&db).await;
    let runtime = Runtime::open(&db, version_registry(old.clone(), new.clone()))
        .await
        .unwrap();
    let call = &pending.pending_approvals[0].call_id;
    runtime.approve_tool_call(&run.id, call).await.unwrap();
    runtime.approve_tool_call(&run.id, call).await.unwrap();
    assert_eq!(
        until(&runtime, &run.id, RunStatus::Success).await.output,
        Some(json!(22))
    );
    assert_eq!(old.load(Ordering::SeqCst), 1);
    assert_eq!(new.load(Ordering::SeqCst), 0);
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}

fn append_effect(path: &Path) {
    writeln!(
        fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap(),
        "once"
    )
    .unwrap();
}

fn crash_registry(dir: &Path, mode: &str) -> Registry {
    let first_path = dir.join("first");
    let first = TypedStep::<i64, i64>::new("first", "1", move |_, input| {
        append_effect(&first_path);
        Ok(input)
    })
    .unwrap();
    let dir = dir.to_owned();
    let mode = mode.to_owned();
    let effect = TypedStep::<i64, i64>::new_async("effect", "1", move |_, input| {
        let dir = dir.clone();
        let mode = mode.clone();
        async move {
            if mode == "before" {
                fs::write(dir.join("barrier"), "started").unwrap();
                std::future::pending::<()>().await;
            }
            append_effect(&dir.join("effect"));
            if mode == "after" {
                fs::write(dir.join("barrier"), "effect").unwrap();
                std::future::pending::<()>().await;
            }
            Ok(input)
        }
    })
    .unwrap()
    .with_approval(true);
    let mut registry = Registry::new();
    registry.register_step(&first).unwrap();
    registry.register_step(&effect).unwrap();
    registry
        .register_workflow(
            first
                .chain("first-node")
                .then("effect-node", &effect)
                .finish("typed", "1")
                .unwrap(),
        )
        .unwrap();
    registry
}

#[test]
#[ignore = "parent test spawns a new process and injects SIGKILL"]
fn typed_step_process_child() {
    let Some(dir) = std::env::var_os("RUZA_TYPED_DIR") else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    let action = std::env::var("RUZA_TYPED_ACTION").unwrap();
    let mode = std::env::var("RUZA_TYPED_MODE").unwrap();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let runtime = Runtime::open(dir.join("workspace.sqlite"), crash_registry(&dir, &mode))
            .await
            .unwrap();
        if action == "prepare" {
            let run = start(&runtime, json!(42), None).await;
            let pending = until(&runtime, &run.id, RunStatus::Suspended).await;
            fs::write(
                dir.join("ids"),
                serde_json::to_vec(
                    &json!({"run":run.id,"call":pending.pending_approvals[0].call_id}),
                )
                .unwrap(),
            )
            .unwrap();
        } else {
            let ids: Value = serde_json::from_slice(&fs::read(dir.join("ids")).unwrap()).unwrap();
            let run = &ruza::RunId::from(ids["run"].as_str().unwrap());
            let call = &ruza::CallId::from(ids["call"].as_str().unwrap());
            if action == "approve" {
                runtime.approve_tool_call(run, call).await.unwrap();
                std::future::pending::<()>().await;
            } else if action == "resolve" {
                until(&runtime, run, RunStatus::OutcomeUnknown).await;
                runtime
                    .resolve(run, call, ruza::Resolution::Completed { output: json!(42) })
                    .await
                    .unwrap();
                until(&runtime, run, RunStatus::Success).await;
            } else {
                let completed = until(&runtime, run, RunStatus::Success).await;
                assert_eq!(completed.output, Some(json!(42)));
                let events = runtime.events(run, 0, 100).await.unwrap();
                assert!(
                    events
                        .events
                        .iter()
                        .any(|event| event.event_type == "tool-result")
                );
            }
        }
        runtime.shutdown(Duration::from_secs(3)).await.unwrap();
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
        .args([
            "--exact",
            "typed_step_process_child",
            "--ignored",
            "--nocapture",
        ])
        .env("RUZA_TYPED_DIR", dir)
        .env("RUZA_TYPED_ACTION", action)
        .env("RUZA_TYPED_MODE", mode)
        .env_remove("RUZA_TEST_COMMIT_BARRIER")
        .stdin(Stdio::null());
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

#[test]
fn typed_steps_keep_unknown_and_committed_results_across_real_process_crashes() {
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
        let deadline = Instant::now() + Duration::from_secs(15);
        while !dir.path().join(marker).exists() {
            assert!(
                child.0.try_wait().unwrap().is_none(),
                "subprocess exited before sync point"
            );
            assert!(Instant::now() < deadline, "sync point timed out");
            std::thread::sleep(Duration::from_millis(10));
        }
        child.0.kill().unwrap();
        child.0.wait().unwrap();
        if mode != "commit" {
            finish(spawn(dir.path(), "resolve", "normal"));
        }
        finish(spawn(dir.path(), "verify", "normal"));
        assert_eq!(
            fs::read_to_string(dir.path().join("first")).unwrap(),
            "once\n"
        );
        if mode == "before" {
            assert!(!dir.path().join("effect").exists());
        } else {
            assert_eq!(
                fs::read_to_string(dir.path().join("effect")).unwrap(),
                "once\n"
            );
        }
    }
}
