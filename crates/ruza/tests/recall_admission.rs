//! External I/O for recall may only happen after the admission pre-check, and mutable state must be revalidated on return.
use ruza::{
    AgentDefinition, AgentModel, DefinitionKind, DefinitionRef, Error, Registry, RunStatus,
    Runtime, ScriptedTurn, StartRun, Target, TargetKind,
    eval::{DatasetItem, ExperimentSpec, ExperimentStatus, Scorer, ScorerKind},
    memory::{ContextWindow, MessageRecallPolicy, WorkingMemoryTarget},
    retrieval::Embedder,
};
use serde_json::{Value, json};
use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, Semaphore};

struct Probe {
    embeddings: AtomicUsize,
    effects: AtomicUsize,
    block_first: bool,
    entered: Notify,
    release: Semaphore,
}
impl Default for Probe {
    fn default() -> Self {
        Self {
            embeddings: AtomicUsize::new(0),
            effects: AtomicUsize::new(0),
            block_first: false,
            entered: Notify::new(),
            release: Semaphore::new(0),
        }
    }
}
impl Embedder for Probe {
    fn model_id(&self) -> &str {
        "offline/admission"
    }
    fn embed<'a>(
        &'a self,
        _: &'a str,
    ) -> Pin<Box<dyn Future<Output = ruza::Result<Vec<f64>>> + Send + 'a>> {
        let index = self.embeddings.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if self.block_first && index == 0 {
                self.entered.notify_one();
                self.release.acquire().await.unwrap().forget();
            }
            Ok(vec![1.0, 0.0])
        })
    }
}
fn registry(probe: Arc<Probe>) -> Registry {
    let mut registry = Registry::new();
    let effect = probe.clone();
    registry
        .register_tool::<Value, Value, _>("effect", "1", false, move |_, input| {
            effect.effects.fetch_add(1, Ordering::SeqCst);
            Ok(input)
        })
        .unwrap();
    registry
        .register_tool::<Value, Value, _>("gate", "1", true, |_, input| Ok(input))
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "agent",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("effect", "effect", json!({})),
                        ScriptedTurn::tool_call("gate", "gate", json!({})),
                        ScriptedTurn::text("done"),
                    ],
                },
            )
            .with_tools(["effect", "gate"]),
        )
        .unwrap();
    registry
        .register_agent(AgentDefinition::new(
            "target",
            "1",
            AgentModel::Scripted {
                turns: vec![ScriptedTurn::text("answer")],
            },
        ))
        .unwrap();
    registry
        .register_agent(AgentDefinition::new(
            "judge",
            "1",
            AgentModel::Scripted {
                turns: vec![ScriptedTurn::text(r#"{"value":1.0,"reason":"matches"}"#)],
            },
        ))
        .unwrap();
    registry
        .register_message_recall(
            MessageRecallPolicy {
                id: "admission".into(),
                version: "1".into(),
                model_id: "offline/admission".into(),
                target: WorkingMemoryTarget::Resource,
                top_k: 1,
                max_chars: 1000,
                max_messages: 100,
            },
            probe,
        )
        .unwrap();
    registry
}
fn request(id: &str, thread: &str) -> StartRun {
    StartRun::new(
        id,
        thread,
        Target::new(TargetKind::Agent, "agent"),
        json!("query"),
    )
}
async fn bounded_start(runtime: &Runtime, request: StartRun) -> ruza::Result<ruza::Run> {
    tokio::time::timeout(Duration::from_secs(5), runtime.start(request))
        .await
        .expect("admission blocked by external embedding or runtime lock")
}
async fn suspended(runtime: &Runtime, id: &str) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == RunStatus::Suspended {
                break;
            }
            assert!(
                !matches!(
                    run.status,
                    RunStatus::Failed | RunStatus::Canceled | RunStatus::OutcomeUnknown
                ),
                "unexpected terminal status: {:?}",
                run.error
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn rejected_requests_do_not_spend_embedding_calls() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::default());
    let runtime = Runtime::open(dir.path().join("db.sqlite"), registry(probe.clone()))
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let archived = runtime.create_thread(None, None).await.unwrap();
    runtime
        .update_thread(&archived.id, None, Some(true))
        .await
        .unwrap();
    let mut invalid_context = request("context", &thread.id);
    invalid_context.request_context = Value::Null;
    let mut invalid_window = request("window", &thread.id);
    invalid_window.context_window = ContextWindow {
        last_messages: 0,
        max_chars: 10,
    };
    let mut absent_target = request("target", &thread.id);
    absent_target.target.id = "missing".into();
    for request in [
        request("", &thread.id),
        invalid_context,
        invalid_window,
        absent_target,
        request("thread", "missing"),
        request("archived", &archived.id),
    ] {
        assert!(bounded_start(&runtime, request).await.is_err());
        assert_eq!(probe.embeddings.load(Ordering::SeqCst), 0);
    }
    let run = bounded_start(&runtime, request("active", &thread.id))
        .await
        .unwrap();
    suspended(&runtime, &run.id).await;
    let count = probe.embeddings.load(Ordering::SeqCst);
    assert!(count > 0, "valid request should go through recall");
    assert!(matches!(
        bounded_start(&runtime, request("busy", &thread.id)).await,
        Err(Error::ThreadBusy)
    ));
    assert_eq!(probe.embeddings.load(Ordering::SeqCst), count);
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test]
async fn admission_rechecks_archive_and_busy_after_embedding_without_holding_gate() {
    for archive in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let probe = Arc::new(Probe {
            block_first: true,
            ..Default::default()
        });
        let runtime = Runtime::open(dir.path().join("db.sqlite"), registry(probe.clone()))
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let waiting = {
            let runtime = runtime.clone();
            let request = request("waiting", &thread.id);
            tokio::spawn(async move { runtime.start(request).await })
        };
        tokio::time::timeout(Duration::from_secs(5), probe.entered.notified())
            .await
            .unwrap();
        if archive {
            tokio::time::timeout(
                Duration::from_secs(5),
                runtime.update_thread(&thread.id, None, Some(true)),
            )
            .await
            .expect("embedding wait held the runtime lock")
            .unwrap();
        } else {
            let competitor = bounded_start(&runtime, request("competitor", &thread.id))
                .await
                .unwrap();
            suspended(&runtime, &competitor.id).await;
        }
        probe.release.add_permits(1);
        let rejected = tokio::time::timeout(Duration::from_secs(5), waiting)
            .await
            .unwrap()
            .unwrap();
        assert!(
            // An archived thread is a conflict; a thread taken by a competing run is busy.
            matches!(rejected, Err(Error::Conflict(_) | Error::ThreadBusy)),
            "admission check must be re-run after embedding returns: {rejected:?}"
        );
        assert_eq!(probe.effects.load(Ordering::SeqCst), usize::from(!archive));
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
    }
}

#[tokio::test]
async fn duplicate_request_committed_during_embedding_reuses_run_and_side_effect() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe {
        block_first: true,
        ..Default::default()
    });
    let runtime = Runtime::open(dir.path().join("db.sqlite"), registry(probe.clone()))
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let original = request("same", &thread.id);
    let waiting = {
        let runtime = runtime.clone();
        let request = original.clone();
        tokio::spawn(async move { runtime.start(request).await })
    };
    tokio::time::timeout(Duration::from_secs(5), probe.entered.notified())
        .await
        .unwrap();
    let first = bounded_start(&runtime, original.clone()).await.unwrap();
    suspended(&runtime, &first.id).await;
    assert_eq!(probe.effects.load(Ordering::SeqCst), 1);
    let boundary = runtime.get_run(&first.id).await.unwrap();
    runtime
        .approve_tool_call(&first.id, &boundary.pending_approvals[0].call_id)
        .await
        .unwrap();
    let completed = tokio::time::timeout(
        Duration::from_secs(5),
        runtime.generate_agent(original.clone()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(completed.status, RunStatus::Success);
    probe.release.add_permits(1);
    let duplicate = tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(duplicate.id, first.id);
    assert_eq!(duplicate.status, RunStatus::Success);
    let count = probe.embeddings.load(Ordering::SeqCst);
    assert_eq!(
        bounded_start(&runtime, original).await.unwrap().id,
        first.id
    );
    assert_eq!(probe.embeddings.load(Ordering::SeqCst), count);
    assert_eq!(probe.effects.load(Ordering::SeqCst), 1);
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test]
async fn experiment_target_and_judge_are_isolated_from_automatic_recall() {
    let dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::default());
    let runtime = Runtime::open(dir.path().join("db.sqlite"), registry(probe.clone()))
        .await
        .unwrap();
    let dataset = runtime
        .save_dataset_version(
            "dataset",
            vec![DatasetItem {
                id: "case".into(),
                input: json!("query"),
                expected: json!("answer"),
            }],
        )
        .await
        .unwrap();
    let experiment = runtime
        .start_experiment(ExperimentSpec {
            request_id: "experiment".into(),
            dataset: dataset.reference,
            target: DefinitionRef {
                kind: DefinitionKind::Agent,
                id: "target".into(),
                version: "1".into(),
            },
            scorers: vec![Scorer {
                id: "judge".into(),
                version: "1".into(),
                kind: ScorerKind::Judge {
                    agent: DefinitionRef {
                        kind: DefinitionKind::Agent,
                        id: "judge".into(),
                        version: "1".into(),
                    },
                    rubric: "check answer".into(),
                },
            }],
        })
        .await
        .unwrap();
    let done = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let current = runtime.get_experiment(&experiment.id).await.unwrap();
            if current.status != ExperimentStatus::Running {
                break current;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(done.status, ExperimentStatus::Completed, "{:?}", done.cases);
    assert_eq!(done.cases[0].scores.len(), 1);
    assert_eq!(done.cases[0].scores[0].value, 1.0);
    assert_eq!(probe.embeddings.load(Ordering::SeqCst), 0);
    runtime.shutdown(Duration::from_secs(2)).await.unwrap();
}
