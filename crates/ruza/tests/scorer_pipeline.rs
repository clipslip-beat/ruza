#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::eval::{
    DatasetItem, Experiment, ExperimentSpec, ExperimentStatus, PipelineContext, PipelineOutput,
    PipelineStage, Scorer, ScorerKind, ScorerPipeline,
};
use ruza::{DefinitionKind, DefinitionRef, Error, Registry, Runtime, Workflow, WorkflowNode};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;

fn next(value: Value) -> ruza::Result<PipelineOutput> {
    Ok(PipelineOutput::Continue { value })
}
fn registry(target_calls: Arc<AtomicUsize>) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("echo", "1", false, move |_, input| {
            target_calls.fetch_add(1, Ordering::SeqCst);
            Ok(input)
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "echo",
            "1",
            WorkflowNode::tool("echo", "echo"),
        ))
        .unwrap();
    registry
}
async fn start(runtime: &Runtime, ids: &[&str]) -> Experiment {
    let dataset = runtime
        .save_dataset_version(
            "samples",
            vec![DatasetItem {
                id: "one".into(),
                input: json!("private sample"),
                expected: json!("private sample"),
            }],
        )
        .await
        .unwrap();
    runtime
        .start_experiment(ExperimentSpec {
            request_id: "pipeline".into(),
            dataset: dataset.reference,
            target: DefinitionRef {
                kind: DefinitionKind::Workflow,
                id: "echo".into(),
                version: "1".into(),
            },
            scorers: ids
                .iter()
                .map(|id| Scorer {
                    id: (*id).into(),
                    version: "1".into(),
                    kind: ScorerKind::Custom { config: json!({}) },
                })
                .collect(),
        })
        .await
        .unwrap()
}
async fn wait(runtime: &Runtime, id: &str) -> Experiment {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let experiment = runtime.get_experiment(id).await.unwrap();
            if experiment.status != ExperimentStatus::Running {
                return experiment;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap()
}
fn simple() -> ScorerPipeline {
    ScorerPipeline::new(
        |_| async { next(Value::Null) },
        |_| async { next(Value::Null) },
        |_| async { next(json!(0.5)) },
        |_| async { next(json!("reason")) },
    )
}
#[test]
fn precise_version_registration_shares_namespace_and_rejects_bad_timeouts() {
    let mut registry = registry(Arc::new(AtomicUsize::new(0)));
    assert!(
        registry
            .register_scorer_pipeline("score", "1", 0, simple())
            .is_err()
    );
    registry
        .register_scorer_pipeline("score", "1", 100, simple())
        .unwrap();
    assert!(matches!(
        registry.register_custom_scorer("score", "1", |_| Ok(1.0)),
        Err(Error::Conflict(_))
    ));
    assert!(
        registry
            .register_scorer_pipeline("score", "1", 100, simple())
            .is_err()
    );
    registry
        .register_scorer_pipeline("score", "2", 100, simple())
        .unwrap();
    registry
        .register_custom_scorer("old", "1", |_| Ok(1.0))
        .unwrap();
    assert!(
        registry
            .register_scorer_pipeline("old", "1", 100, simple())
            .is_err()
    );
}

#[tokio::test]
async fn shutdown_reopen_reuses_committed_stages_and_target_with_private_accumulation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pipeline.sqlite");
    let target_calls = Arc::new(AtomicUsize::new(0));
    let preprocess_calls = Arc::new(AtomicUsize::new(0));
    let analyze_calls = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(tokio::sync::Notify::new());
    let mut first = registry(target_calls.clone());
    let counter = preprocess_calls.clone();
    let analyzing = analyze_calls.clone();
    let signal = entered.clone();
    first
        .register_scorer_pipeline(
            "pipe",
            "1",
            60_000,
            ScorerPipeline::new(
                move |ctx| {
                    let counter = counter.clone();
                    async move {
                        counter.fetch_add(1, Ordering::SeqCst);
                        assert_eq!(ctx.sample.input, json!("private sample"));
                        next(json!({"private_intermediate_secret": "private secret"}))
                    }
                },
                move |ctx| {
                    let signal = signal.clone();
                    let analyzing = analyzing.clone();
                    async move {
                        analyzing.fetch_add(1, Ordering::SeqCst);
                        assert_eq!(
                            ctx.results[&PipelineStage::Preprocess]["private_intermediate_secret"],
                            "private secret"
                        );
                        signal.notify_one();
                        std::future::pending().await
                    }
                },
                |_| async { next(json!(0.5)) },
                |_| async { next(json!("reason")) },
            ),
        )
        .unwrap();
    let runtime = Runtime::open(&path, first).await.unwrap();
    let experiment = start(&runtime, &["pipe"]).await;
    tokio::time::timeout(Duration::from_secs(3), entered.notified())
        .await
        .unwrap();
    let before = runtime.get_experiment(&experiment.id).await.unwrap();
    assert!(before.cases[0].scores.is_empty());
    assert!(
        !serde_json::to_string(&before)
            .unwrap()
            .contains("private_intermediate_secret")
    );
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    drop(runtime);
    let mut second = registry(target_calls.clone());
    let counter = preprocess_calls.clone();
    let analyzing = analyze_calls.clone();
    second
        .register_scorer_pipeline(
            "pipe",
            "1",
            1000,
            ScorerPipeline::new(
                move |_| {
                    let counter = counter.clone();
                    async move {
                        counter.fetch_add(1, Ordering::SeqCst);
                        panic!("committed preprocess must not rerun")
                    }
                },
                move |ctx| {
                    let analyzing = analyzing.clone();
                    async move {
                        analyzing.fetch_add(1, Ordering::SeqCst);
                        assert!(ctx.results[&PipelineStage::Preprocess].is_object());
                        next(json!("analysis"))
                    }
                },
                |ctx: PipelineContext| async move {
                    assert_eq!(ctx.results.len(), 2);
                    next(json!(0.75))
                },
                |ctx: PipelineContext| async move {
                    assert_eq!(ctx.results[&PipelineStage::Score], json!(0.75));
                    next(json!("full reason"))
                },
            ),
        )
        .unwrap();
    let runtime = Runtime::open(&path, second).await.unwrap();
    let done = wait(&runtime, &experiment.id).await;
    assert_eq!(done.cases[0].scores[0].value, 0.75);
    assert_eq!(
        done.cases[0].scores[0].reason.as_deref(),
        Some("full reason")
    );
    assert_eq!(done.cases[0].run_id, before.cases[0].run_id);
    assert_eq!(target_calls.load(Ordering::SeqCst), 1);
    assert_eq!(preprocess_calls.load(Ordering::SeqCst), 1);
    assert_eq!(analyze_calls.load(Ordering::SeqCst), 2);
    assert!(
        !serde_json::to_string(&done)
            .unwrap()
            .contains("private_intermediate_secret")
    );
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;
    let runtime = Runtime::open(&path, registry(target_calls.clone()))
        .await
        .unwrap();
    assert_eq!(runtime.get_experiment(&experiment.id).await.unwrap(), done);
    assert_eq!(target_calls.load(Ordering::SeqCst), 1);
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test]
async fn every_stage_error_is_identified_and_sanitized_and_skip_stops_pipeline() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = registry(Arc::new(AtomicUsize::new(0)));
    for stage in [
        PipelineStage::Preprocess,
        PipelineStage::Analyze,
        PipelineStage::Score,
        PipelineStage::Reason,
    ] {
        let handler = move |current| async move {
            if stage == current {
                Err(Error::Invalid("private-error-secret".into()))
            } else if current == PipelineStage::Score {
                next(json!(1.0))
            } else {
                next(json!("ok"))
            }
        };
        registry
            .register_scorer_pipeline(
                format!("{stage:?}"),
                "1",
                1000,
                ScorerPipeline::new(
                    move |_| handler(PipelineStage::Preprocess),
                    move |_| handler(PipelineStage::Analyze),
                    move |_| handler(PipelineStage::Score),
                    move |_| handler(PipelineStage::Reason),
                ),
            )
            .unwrap();
    }
    registry
        .register_scorer_pipeline(
            "skip",
            "1",
            1000,
            ScorerPipeline::new(
                |_| async { next(Value::Null) },
                |_| async {
                    Ok(PipelineOutput::NotScorable {
                        reason: "insufficient evidence".into(),
                    })
                },
                |_| async { panic!("must not execute after not_scorable") },
                |_| async { panic!("must not execute after not_scorable") },
            ),
        )
        .unwrap();
    registry
        .register_scorer_pipeline(
            "invalid",
            "1",
            1000,
            ScorerPipeline::new(
                |_| async { next(Value::Null) },
                |_| async { next(Value::Null) },
                |_| async { next(json!("private-invalid-secret")) },
                |_| async { next(json!("reason")) },
            ),
        )
        .unwrap();
    registry
        .register_scorer_pipeline(
            "timeout",
            "1",
            15,
            ScorerPipeline::new(
                |_| async { next(Value::Null) },
                |_| async { std::future::pending().await },
                |_| async { next(json!(1)) },
                |_| async { next(json!("reason")) },
            ),
        )
        .unwrap();
    let runtime = Runtime::open(dir.path().join("errors.sqlite"), registry)
        .await
        .unwrap();
    let experiment = start(
        &runtime,
        &[
            "Preprocess",
            "Analyze",
            "Score",
            "Reason",
            "skip",
            "invalid",
            "timeout",
        ],
    )
    .await;
    let done = wait(&runtime, &experiment.id).await;
    let case = &done.cases[0];
    assert_eq!(case.scorer_errors.len(), 6);
    for (error, stage) in
        case.scorer_errors
            .iter()
            .take(4)
            .zip(["preprocess", "analyze", "score", "reason"])
    {
        assert!(
            error
                .error
                .message
                .contains(&format!("{stage}: execution_failed"))
        );
    }
    assert!(
        case.scorer_errors[4]
            .error
            .message
            .contains("score: invalid_output")
    );
    assert!(
        case.scorer_errors[5]
            .error
            .message
            .contains("analyze: timeout")
    );
    assert_eq!(case.not_scorable.len(), 1);
    assert_eq!(case.not_scorable[0].reason, "insufficient evidence");
    assert!(
        !serde_json::to_string(&done)
            .unwrap()
            .contains("private-error-secret")
    );
    assert!(
        !serde_json::to_string(&done)
            .unwrap()
            .contains("private-invalid-secret")
    );
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test]
async fn cancellation_drops_stage_without_committing_or_running_later_stages() {
    let dir = tempfile::tempdir().unwrap();
    let signal = Arc::new(tokio::sync::Notify::new());
    let entered = signal.clone();
    let dropped = Arc::new(AtomicBool::new(false));
    let drop_flag = dropped.clone();
    let mut registry = registry(Arc::new(AtomicUsize::new(0)));
    registry
        .register_scorer_pipeline(
            "pending",
            "1",
            60_000,
            ScorerPipeline::new(
                |_| async { next(Value::Null) },
                move |_| {
                    let signal = signal.clone();
                    let drop_flag = drop_flag.clone();
                    async move {
                        let _drop = DropFlag(drop_flag);
                        signal.notify_one();
                        std::future::pending().await
                    }
                },
                |_| async { panic!("must not score after cancellation") },
                |_| async { panic!("must not generate reason after cancellation") },
            ),
        )
        .unwrap();
    let runtime = Runtime::open(dir.path().join("cancel.sqlite"), registry)
        .await
        .unwrap();
    let experiment = start(&runtime, &["pending"]).await;
    tokio::time::timeout(Duration::from_secs(3), entered.notified())
        .await
        .unwrap();
    runtime.cancel_experiment(&experiment.id).await.unwrap();
    let done = wait(&runtime, &experiment.id).await;
    assert_eq!(done.status, ExperimentStatus::Cancelled);
    assert!(done.cases[0].scores.is_empty());
    assert!(done.cases[0].scorer_errors.is_empty());
    tokio::time::timeout(Duration::from_secs(2), async {
        while !dropped.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test]
async fn oversized_intermediate_and_public_reasons_fail_without_leaking_values() {
    let dir = tempfile::tempdir().unwrap();
    let mut registry = registry(Arc::new(AtomicUsize::new(0)));
    registry
        .register_scorer_pipeline(
            "large",
            "1",
            1000,
            ScorerPipeline::new(
                |_| async { next(json!("x".repeat(1_048_576))) },
                |_| async { panic!("must not continue after exceeding limit") },
                |_| async { next(json!(1)) },
                |_| async { next(json!("ok")) },
            ),
        )
        .unwrap();
    registry
        .register_scorer_pipeline(
            "reason",
            "1",
            1000,
            ScorerPipeline::new(
                |_| async { next(Value::Null) },
                |_| async { next(Value::Null) },
                |_| async { next(json!(1)) },
                |_| async { next(json!("private-secret".repeat(2000))) },
            ),
        )
        .unwrap();
    registry
        .register_scorer_pipeline(
            "skip",
            "1",
            1000,
            ScorerPipeline::new(
                |_| async {
                    Ok(PipelineOutput::NotScorable {
                        reason: "private-secret".repeat(2000),
                    })
                },
                |_| async { panic!("must not continue after exceeding limit") },
                |_| async { next(json!(1)) },
                |_| async { next(json!("ok")) },
            ),
        )
        .unwrap();
    let runtime = Runtime::open(dir.path().join("size.sqlite"), registry)
        .await
        .unwrap();
    let experiment = start(&runtime, &["large", "reason", "skip"]).await;
    let done = wait(&runtime, &experiment.id).await;
    assert_eq!(done.cases[0].scorer_errors.len(), 3);
    assert!(done.cases[0].not_scorable.is_empty());
    assert!(
        !serde_json::to_string(&done)
            .unwrap()
            .contains("private-secret")
    );
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}

fn record(root: &std::path::Path, name: &str) {
    use std::io::Write;
    writeln!(
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(root.join(name))
            .unwrap(),
        "called"
    )
    .unwrap();
}
fn process_registry(root: &std::path::Path, prepare: bool) -> Registry {
    let mut registry = Registry::new();
    let target_root = root.to_owned();
    registry
        .register_tool::<Value, Value, _>("echo", "1", false, move |_, input| {
            record(&target_root, "target");
            Ok(input)
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "echo",
            "1",
            WorkflowNode::tool("echo", "echo"),
        ))
        .unwrap();
    let pre_root = root.to_owned();
    let analysis_root = root.to_owned();
    let score_root = root.to_owned();
    let reason_root = root.to_owned();
    registry
        .register_scorer_pipeline(
            "pipe",
            "1",
            60_000,
            ScorerPipeline::new(
                move |_| {
                    let root = pre_root.clone();
                    async move {
                        record(&root, "preprocess");
                        next(json!({"private-stage-secret": true}))
                    }
                },
                move |ctx| {
                    let root = analysis_root.clone();
                    async move {
                        record(&root, "analyze");
                        assert_eq!(
                            ctx.results[&PipelineStage::Preprocess]["private-stage-secret"],
                            true
                        );
                        if prepare {
                            std::fs::write(root.join("entered"), "ready").unwrap();
                            std::future::pending::<()>().await;
                        }
                        next(json!("analysis"))
                    }
                },
                move |_| {
                    let root = score_root.clone();
                    async move {
                        record(&root, "score");
                        next(json!(0.8))
                    }
                },
                move |_| {
                    let root = reason_root.clone();
                    async move {
                        record(&root, "reason");
                        next(json!("reason"))
                    }
                },
            ),
        )
        .unwrap();
    registry
}

#[test]
#[ignore = "standalone process entry point dispatched by the parent test"]
fn scorer_pipeline_process_harness() {
    let Ok(root) = std::env::var("RUZA_PIPELINE_PROCESS_DIR") else {
        return;
    };
    let root = std::path::Path::new(&root);
    let prepare = std::env::var("RUZA_PIPELINE_PROCESS_PREPARE").as_deref() == Ok("yes");
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let runtime = Runtime::open(root.join("cold.sqlite"), process_registry(root, prepare))
            .await
            .unwrap();
        if prepare {
            let experiment = start(&runtime, &["pipe"]).await;
            while !root.join("entered").exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let current = runtime.get_experiment(&experiment.id).await.unwrap();
            std::fs::write(
                root.join("baseline.json"),
                serde_json::to_vec(&current).unwrap(),
            )
            .unwrap();
            std::fs::write(root.join("ready"), "ready").unwrap();
            std::future::pending::<()>().await;
        } else {
            let previous: Experiment =
                serde_json::from_slice(&std::fs::read(root.join("baseline.json")).unwrap())
                    .unwrap();
            let done = wait(&runtime, &previous.id).await;
            assert_eq!(done.cases[0].run_id, previous.cases[0].run_id);
            assert_eq!(done.cases[0].scores[0].value, 0.8);
            assert!(
                !serde_json::to_string(&done)
                    .unwrap()
                    .contains("private-stage-secret")
            );
            runtime.shutdown(Duration::from_secs(2)).await.unwrap();
        }
    });
}

#[test]
fn sigkill_two_cold_reopens_reuse_target_and_committed_stages() {
    use std::process::{Command, Stdio};
    let dir = tempfile::tempdir().unwrap();
    let command = |prepare| {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--ignored",
                "--exact",
                "scorer_pipeline_process_harness",
                "--nocapture",
            ])
            .env("RUZA_PIPELINE_PROCESS_DIR", dir.path())
            .env(
                "RUZA_PIPELINE_PROCESS_PREPARE",
                if prepare { "yes" } else { "no" },
            )
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit());
        command
    };
    let mut child = command(true).spawn().unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while !dir.path().join("ready").exists() {
        if std::time::Instant::now() >= deadline || child.try_wait().unwrap().is_some() {
            let _ = child.kill();
            let _ = child.wait();
            panic!("stage commit barrier not reached");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    child.kill().unwrap();
    assert!(!child.wait().unwrap().success());
    for _ in 0..2 {
        assert!(command(false).status().unwrap().success());
    }
    for (name, expected) in [
        ("target", 1),
        ("preprocess", 1),
        ("analyze", 2),
        ("score", 1),
        ("reason", 1),
    ] {
        assert_eq!(
            std::fs::read_to_string(dir.path().join(name))
                .unwrap()
                .lines()
                .count(),
            expected,
            "{name}"
        );
    }
}

struct DropFlag(Arc<AtomicBool>);
impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}
