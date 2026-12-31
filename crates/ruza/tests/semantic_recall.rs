#[path = "support/workspace.rs"]
mod workspace_support;
use ruza::memory::{ContextWindow, MessageRecallPolicy, WorkingMemoryTarget};
use ruza::retrieval::Embedder;
use ruza::{
    AgentDefinition, AgentModel, Registry, RunStatus, Runtime, ScriptedTurn, StartRun, Target,
    TargetKind,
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

struct OfflineEmbedder {
    calls: Arc<AtomicUsize>,
    fail: bool,
}
impl Embedder for OfflineEmbedder {
    fn model_id(&self) -> &str {
        "offline/messages-v1"
    }
    fn embed<'a>(
        &'a self,
        text: &'a str,
    ) -> Pin<Box<dyn Future<Output = ruza::Result<Vec<f64>>> + Send + 'a>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if self.fail {
                return Err(ruza::Error::Internal(
                    "offline index must not re-query".into(),
                ));
            }
            Ok(if text.contains('猫') {
                vec![1.0, 0.0]
            } else {
                vec![0.0, 1.0]
            })
        })
    }
}
fn registry(calls: Arc<AtomicUsize>, fail: bool) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("gate", "1", true, |_, input| Ok(input))
        .unwrap();
    registry
        .register_agent(AgentDefinition::new(
            "seed",
            "1",
            AgentModel::Scripted {
                turns: vec![ScriptedTurn::text("preference remembered")],
            },
        ))
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "recall",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("gate-call", "gate", json!({})),
                        ScriptedTurn::text("recall completed"),
                    ],
                },
            )
            .with_tools(["gate"]),
        )
        .unwrap();
    registry
        .register_message_recall(
            MessageRecallPolicy {
                id: "preferences".into(),
                version: "1".into(),
                model_id: "offline/messages-v1".into(),
                target: WorkingMemoryTarget::Resource,
                top_k: 1,
                max_chars: 1000,
                max_messages: 100,
            },
            Arc::new(OfflineEmbedder { calls, fail }),
        )
        .unwrap();
    registry
}
async fn until(runtime: &Runtime, id: &ruza::RunId, status: RunStatus) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if run.status == status {
                return run;
            }
            assert!(
                !matches!(
                    run.status,
                    RunStatus::Failed | RunStatus::Canceled | RunStatus::OutcomeUnknown
                ),
                "{:?}",
                run.error
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap()
}
async fn audit(path: &std::path::Path, run: &str) -> Value {
    let pool = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(path)
            .read_only(true),
    )
    .await
    .unwrap();
    let raw: String = sqlx::query_scalar("SELECT recall_snapshot FROM run_contexts WHERE run_id=?")
        .bind(run)
        .fetch_one(&pool)
        .await
        .unwrap();
    pool.close().await;
    serde_json::from_str(&raw).unwrap()
}

#[tokio::test]
async fn automatic_message_recall_freezes_semantics_and_restart_never_reembeds() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let calls = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(&path, registry(calls.clone(), false))
        .await
        .unwrap();
    let source = runtime
        .create_thread(None, Some("alice".into()))
        .await
        .unwrap();
    let seed = runtime
        .start(StartRun::new(
            "seed-request",
            &source.id,
            Target::new(TargetKind::Agent, "seed"),
            json!("猫喜欢阳光"),
        ))
        .await
        .unwrap();
    until(&runtime, &seed.id, RunStatus::Success).await;
    let target = runtime
        .create_thread(None, Some("alice".into()))
        .await
        .unwrap();
    let request = StartRun::new(
        "recall-request",
        &target.id,
        Target::new(TargetKind::Agent, "recall"),
        json!("猫的偏好"),
    )
    .with_context_window(ContextWindow {
        last_messages: 0,
        max_chars: 0,
    });
    let run = runtime.start(request.clone()).await.unwrap();
    let waiting = until(&runtime, &run.id, RunStatus::Suspended).await;
    let original = audit(&path, &run.id).await;
    assert_eq!(
        original["message"]["hits"][0]["message"]["content"],
        json!("猫喜欢阳光")
    );
    assert_eq!(
        original["message"]["hits"][0]["message"]["thread_id"],
        source.id
    );
    assert_eq!(original["message"]["policy"]["version"], "1");
    assert!(calls.load(Ordering::SeqCst) > 0);
    let count = calls.load(Ordering::SeqCst);
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    workspace_support::wait_for_release(&path).await;
    let runtime = Runtime::open(&path, registry(calls.clone(), true))
        .await
        .unwrap();
    assert_eq!(runtime.start(request).await.unwrap().id, run.id);
    let approval = &waiting.pending_approvals[0];
    runtime
        .approve_tool_call(&run.id, &approval.call_id)
        .await
        .unwrap();
    until(&runtime, &run.id, RunStatus::Success).await;
    assert_eq!(calls.load(Ordering::SeqCst), count);
    assert_eq!(audit(&path, &run.id).await, original);
}

#[tokio::test]
async fn automatic_recall_does_not_duplicate_messages_in_history_window() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db.sqlite");
    let calls = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(&path, registry(calls, false)).await.unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let seed = runtime
        .start(StartRun::new(
            "seed",
            &thread.id,
            Target::new(TargetKind::Agent, "seed"),
            json!("猫喜欢阳光"),
        ))
        .await
        .unwrap();
    until(&runtime, &seed.id, RunStatus::Success).await;
    let run = runtime
        .start(StartRun::new(
            "recall",
            &thread.id,
            Target::new(TargetKind::Agent, "recall"),
            json!("猫"),
        ))
        .await
        .unwrap();
    until(&runtime, &run.id, RunStatus::Suspended).await;
    let snapshot = audit(&path, &run.id).await;
    assert_eq!(snapshot["message"]["hits"], json!([]));
    assert_eq!(snapshot["message"]["policy"]["id"], "preferences");
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}
