#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::eval::{
    CaseStatus, DatasetItem, Experiment, ExperimentSpec, ExperimentStatus, Scorer, ScorerKind,
    ScorerOutcome,
};
use ruza::{DefinitionKind, DefinitionRef, Error, Registry, Runtime, Workflow, WorkflowNode};
use serde_json::json;
use std::{
    fs,
    io::Write,
    path::Path,
    process::{Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<serde_json::Value, serde_json::Value, _>("echo", "1", false, |_, input| {
            Ok(input)
        })
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "echo",
            "1",
            WorkflowNode::tool("step", "echo"),
        ))
        .unwrap();
    registry
}

fn scorer(id: &str) -> Scorer {
    Scorer {
        id: id.into(),
        version: "1".into(),
        kind: ScorerKind::Custom {
            config: json!({"weight": 0.75}),
        },
    }
}

fn score(value: f64) -> ScorerOutcome {
    ScorerOutcome::Score {
        value,
        reason: Some("async scoring reason".into()),
    }
}

async fn start(runtime: &Runtime, ids: &[&str], cases: usize) -> Experiment {
    let dataset = runtime
        .save_dataset_version(
            "examples",
            (0..cases)
                .map(|i| DatasetItem {
                    id: i.to_string(),
                    input: json!({"text": "中文"}),
                    expected: json!({"text": "中文"}),
                })
                .collect(),
        )
        .await
        .unwrap();
    runtime
        .start_experiment(ExperimentSpec {
            request_id: "experiment".into(),
            dataset: dataset.reference,
            target: DefinitionRef {
                kind: DefinitionKind::Workflow,
                id: "echo".into(),
                version: "1".into(),
            },
            scorers: ids.iter().map(|id| scorer(id)).collect(),
        })
        .await
        .unwrap()
}

async fn wait(runtime: &Runtime, id: &str) -> Experiment {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let experiment = runtime.get_experiment(id).await.unwrap();
            if experiment.status != ExperimentStatus::Running {
                break experiment;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[test]
fn registration_shares_version_namespace_and_validates_timeout_range() {
    let mut registry = registry();
    assert!(
        registry
            .register_async_scorer("zero", "1", 0, |_| async { Ok(score(1.0)) })
            .is_err()
    );
    assert!(
        registry
            .register_async_scorer("huge", "1", u64::MAX, |_| async { Ok(score(1.0)) })
            .is_err()
    );
    registry
        .register_async_scorer("async", "1", 100, |_| async { Ok(score(1.0)) })
        .unwrap();
    assert!(matches!(
        registry.register_custom_scorer("async", "1", |_| Ok(1.0)),
        Err(Error::Conflict(_))
    ));
    registry
        .register_custom_scorer("sync", "1", |_| Ok(1.0))
        .unwrap();
    assert!(matches!(
        registry.register_async_scorer("sync", "1", 100, |_| async { Ok(score(1.0)) }),
        Err(Error::Conflict(_))
    ));
}

#[tokio::test]
async fn async_outcomes_timeout_panics_and_errors_are_isolated_per_scorer() {
    let dir = tempfile::tempdir().unwrap();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let timed_out = Arc::new(AtomicBool::new(false));
    let mut registry = registry();
    let signal = entered.clone();
    let permit = release.clone();
    registry
        .register_async_scorer("async", "1", 2000, move |input| {
            let signal = signal.clone();
            let permit = permit.clone();
            async move {
                signal.notify_one();
                permit.notified().await;
                assert_eq!(input.output, input.expected);
                assert_eq!(input.input, json!({"text": "中文"}));
                Ok(score(input.config["weight"].as_f64().unwrap()))
            }
        })
        .unwrap();
    registry
        .register_async_scorer("skip", "1", 100, |_| async {
            Ok(ScorerOutcome::NotScorable {
                reason: "missing comparable evidence".into(),
            })
        })
        .unwrap();
    registry
        .register_async_scorer("error", "1", 100, |_| async {
            Err(Error::Invalid("private-case-token-123".into()))
        })
        .unwrap();
    registry
        .register_async_scorer("panic_poll", "1", 100, |_| async {
            panic!("async poll panic");
        })
        .unwrap();
    registry
        .register_async_scorer(
            "panic_create",
            "1",
            100,
            |_| -> std::future::Ready<ruza::Result<ScorerOutcome>> {
                panic!("constructor panic");
            },
        )
        .unwrap();
    registry
        .register_async_scorer("nan", "1", 100, |_| async { Ok(score(f64::NAN)) })
        .unwrap();
    let timeout_flag = timed_out.clone();
    registry
        .register_async_scorer("timeout", "1", 25, move |_| {
            let flag = timeout_flag.clone();
            async move {
                let _guard = Dropped(flag);
                std::future::pending().await
            }
        })
        .unwrap();
    registry
        .register_custom_scorer("sync", "1", |_| Ok(1.0))
        .unwrap();
    let runtime = Runtime::open(dir.path().join("async.sqlite"), registry)
        .await
        .unwrap();
    let experiment = start(
        &runtime,
        &[
            "async",
            "skip",
            "error",
            "panic_poll",
            "panic_create",
            "nan",
            "timeout",
            "sync",
        ],
        1,
    )
    .await;
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .unwrap();
    let pending = runtime.get_experiment(&experiment.id).await.unwrap();
    assert_eq!(pending.cases[0].output, Some(json!({"text": "中文"})));
    assert!(pending.cases[0].scores.is_empty());
    release.notify_one();
    let done = wait(&runtime, &experiment.id).await;
    let case = &done.cases[0];
    assert_eq!(case.status, CaseStatus::Completed);
    assert_eq!(
        case.scores
            .iter()
            .map(|s| (s.scorer_id.as_str(), s.value))
            .collect::<Vec<_>>(),
        vec![("async", 0.75), ("sync", 1.0)]
    );
    assert_eq!(
        case.scores[0].reason.as_deref(),
        Some("async scoring reason")
    );
    assert_eq!(case.not_scorable.len(), 1);
    assert_eq!(case.not_scorable[0].scorer_id, "skip");
    assert_eq!(case.not_scorable[0].reason, "missing comparable evidence");
    assert_eq!(case.scorer_errors.len(), 5);
    assert!(
        !serde_json::to_string(case)
            .unwrap()
            .contains("private-case-token-123")
    );
    assert!(timed_out.load(Ordering::SeqCst));
    assert!(
        case.scorer_errors
            .iter()
            .any(|e| e.scorer_id == "timeout" && e.error.message.contains("timed out"))
    );
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}

struct Dropped(Arc<AtomicBool>);
impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn cancellation_drops_inflight_future_and_stops_remaining_cases() {
    let dir = tempfile::tempdir().unwrap();
    let entered = Arc::new(tokio::sync::Notify::new());
    let dropped = Arc::new(AtomicBool::new(false));
    let mut registry = registry();
    let signal = entered.clone();
    let flag = dropped.clone();
    registry
        .register_async_scorer("pending", "1", 60_000, move |_| {
            let signal = signal.clone();
            let flag = flag.clone();
            async move {
                let _guard = Dropped(flag);
                signal.notify_one();
                std::future::pending().await
            }
        })
        .unwrap();
    let path = dir.path().join("cancel.sqlite");
    let runtime = Runtime::open(&path, registry).await.unwrap();
    let experiment = start(&runtime, &["pending"], 2).await;
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .unwrap();
    runtime.cancel_experiment(&experiment.id).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !dropped.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let cancelled = runtime.get_experiment(&experiment.id).await.unwrap();
    assert_eq!(cancelled.status, ExperimentStatus::Cancelled);
    assert_eq!(cancelled.cases[0].status, CaseStatus::Cancelled);
    assert_eq!(cancelled.cases[1].status, CaseStatus::Cancelled);
    assert!(cancelled.cases[1].run_id.is_none());
    assert!(cancelled.cases[0].scores.is_empty());
    assert!(cancelled.cases[0].scorer_errors.is_empty());
    assert!(cancelled.cases[0].not_scorable.is_empty());
    assert_eq!(runtime.list_runs(None).await.unwrap().len(), 1);
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;
    let reopened = Runtime::open(&path, self::registry()).await.unwrap();
    assert_eq!(
        reopened.get_experiment(&experiment.id).await.unwrap(),
        cancelled
    );
    reopened.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test]
async fn shutdown_drops_uncommitted_async_work_and_reopens_without_rerunning_target() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shutdown.sqlite");
    let entered = Arc::new(tokio::sync::Notify::new());
    let dropped = Arc::new(AtomicBool::new(false));
    let mut registry = registry();
    let signal = entered.clone();
    let flag = dropped.clone();
    registry
        .register_async_scorer("pending", "1", 60_000, move |_| {
            let signal = signal.clone();
            let flag = flag.clone();
            async move {
                let _guard = Dropped(flag);
                signal.notify_one();
                std::future::pending().await
            }
        })
        .unwrap();
    let runtime = Runtime::open(&path, registry).await.unwrap();
    let experiment = start(&runtime, &["pending"], 1).await;
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .unwrap();
    let run_id = runtime.get_experiment(&experiment.id).await.unwrap().cases[0]
        .run_id
        .clone();
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    assert!(dropped.load(Ordering::SeqCst));
    drop(runtime);
    workspace_support::wait_for_release(&path).await;
    let mut registry = self::registry();
    registry
        .register_async_scorer("pending", "1", 60_000, |_| async { Ok(score(0.5)) })
        .unwrap();
    let runtime = Runtime::open(&path, registry).await.unwrap();
    let done = wait(&runtime, &experiment.id).await;
    assert_eq!(done.cases[0].run_id, run_id);
    assert_eq!(done.cases[0].scores[0].value, 0.5);
    assert_eq!(runtime.list_runs(None).await.unwrap().len(), 1);
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}

fn record(dir: &Path, name: &str) {
    writeln!(
        fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join(name))
            .unwrap(),
        "called"
    )
    .unwrap();
}

fn recovery_registry(dir: &Path, prepare: bool) -> Registry {
    let mut registry = Registry::new();
    let root = dir.to_owned();
    registry
        .register_tool::<serde_json::Value, serde_json::Value, _>(
            "echo",
            "1",
            false,
            move |_, input| {
                record(&root, "target");
                Ok(input)
            },
        )
        .unwrap();
    registry
        .register_workflow(Workflow::new(
            "echo",
            "1",
            WorkflowNode::tool("step", "echo"),
        ))
        .unwrap();
    for id in ["score", "skip", "pending"] {
        let root = dir.to_owned();
        registry
            .register_async_scorer(id, "1", 60_000, move |_| {
                let root = root.clone();
                async move {
                    record(&root, id);
                    match id {
                        "score" => Ok(score(0.75)),
                        "skip" => Ok(ScorerOutcome::NotScorable {
                            reason: "sample is not scorable".into(),
                        }),
                        _ if prepare => {
                            fs::write(root.join("entered"), "ready").unwrap();
                            std::future::pending().await
                        }
                        _ => Ok(score(1.0)),
                    }
                }
            })
            .unwrap();
    }
    registry
}

#[test]
#[ignore = "new-process entry point dispatched by the parent test"]
fn async_scorer_process_harness() {
    let Ok(root) = std::env::var("RUZA_ASYNC_SCORER_DIR") else {
        return;
    };
    let root = Path::new(&root);
    let prepare = std::env::var("RUZA_ASYNC_SCORER_PREPARE").as_deref() == Ok("yes");
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let runtime = Runtime::open(root.join("cold.sqlite"), recovery_registry(root, prepare))
            .await
            .unwrap();
        if prepare {
            let experiment = start(&runtime, &["score", "skip", "pending"], 1).await;
            while !root.join("entered").exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let current = runtime.get_experiment(&experiment.id).await.unwrap();
            fs::write(
                root.join("baseline.json"),
                serde_json::to_vec(&current).unwrap(),
            )
            .unwrap();
            fs::write(root.join("ready"), "ready").unwrap();
            std::future::pending::<()>().await;
        } else {
            let previous: Experiment =
                serde_json::from_slice(&fs::read(root.join("baseline.json")).unwrap()).unwrap();
            let done = wait(&runtime, &previous.id).await;
            assert_eq!(done.cases[0].status, CaseStatus::Completed);
            assert_eq!(done.cases[0].run_id, previous.cases[0].run_id);
            assert_eq!(done.cases[0].scores.len(), 2);
            assert_eq!(done.cases[0].not_scorable, previous.cases[0].not_scorable);
            assert!(done.cases[0].scorer_errors.is_empty());
            assert_eq!(runtime.list_runs(None).await.unwrap().len(), 1);
            runtime.shutdown(Duration::from_secs(2)).await.unwrap();
        }
    });
}

#[test]
fn sigkill_preserves_committed_score_and_not_scorable_across_two_cold_processes() {
    let dir = tempfile::tempdir().unwrap();
    let command = |prepare: bool| {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--ignored",
                "--exact",
                "async_scorer_process_harness",
                "--nocapture",
            ])
            .env("RUZA_ASYNC_SCORER_DIR", dir.path())
            .env(
                "RUZA_ASYNC_SCORER_PREPARE",
                if prepare { "yes" } else { "no" },
            )
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit());
        command
    };
    let mut child = command(true).spawn().unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !dir.path().join("ready").exists() {
        if Instant::now() > deadline || child.try_wait().unwrap().is_some() {
            let _ = child.kill();
            let _ = child.wait();
            panic!("score commit barrier not reached");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    child.kill().unwrap();
    assert!(!child.wait().unwrap().success());
    for _ in 0..2 {
        assert!(command(false).status().unwrap().success());
    }
    for (name, expected) in [("target", 1), ("score", 1), ("skip", 1), ("pending", 2)] {
        assert_eq!(
            fs::read_to_string(dir.path().join(name))
                .unwrap()
                .lines()
                .count(),
            expected,
            "{name}"
        );
    }
}

#[test]
fn legacy_case_defaults_not_scorable_and_outcome_roundtrips() {
    let legacy = json!({"case_id":"c", "thread_id":"t", "run_id":null,"input":null,"expected":null,"output":null,"error":null,"status":"pending","scores":[]});
    let case: ruza::eval::ExperimentCase = serde_json::from_value(legacy).unwrap();
    assert!(case.not_scorable.is_empty());
    assert!(
        serde_json::to_value(case).unwrap()["not_scorable"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let outcome = ScorerOutcome::NotScorable {
        reason: "insufficient evidence".into(),
    };
    assert_eq!(
        serde_json::to_value(&outcome).unwrap(),
        json!({"kind":"not_scorable", "reason":"insufficient evidence"})
    );
    assert_eq!(
        serde_json::from_value::<ScorerOutcome>(serde_json::to_value(&outcome).unwrap()).unwrap(),
        outcome
    );
}
