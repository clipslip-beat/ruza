use ruza::{
    AgentDefinition, AgentModel, BudgetSpec, Error, Registry, RunStatus, Runtime, ScriptedTurn,
    StartRun, Target, TargetKind,
};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

fn registry(effects: Arc<AtomicUsize>) -> Registry {
    let mut registry = Registry::new();
    registry
        .register_tool::<Value, Value, _>("effect", "1", false, move |_, input| {
            effects.fetch_add(1, Ordering::SeqCst);
            Ok(input)
        })
        .unwrap();
    registry
        .register_agent(
            AgentDefinition::new(
                "worker",
                "1",
                AgentModel::Scripted {
                    turns: vec![
                        ScriptedTurn::tool_call("first", "effect", json!({})),
                        ScriptedTurn::tool_call("second", "effect", json!({})),
                        ScriptedTurn::text("done"),
                    ],
                },
            )
            .with_tools(["effect"]),
        )
        .unwrap();
    registry
}

#[tokio::test]
async fn admission_budget_counts_first_dispatch_and_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("budget.sqlite");
    let effects = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(&path, registry(effects.clone()))
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let request = StartRun::new(
        "atomic",
        &thread.id,
        Target::new(TargetKind::Agent, "worker"),
        json!("go"),
    );
    let spec = BudgetSpec::new().with_max_model_dispatches(1);
    let run = runtime
        .start_with_budget(request.clone(), spec.clone())
        .await
        .unwrap();
    let finished = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = runtime.get_run(&run.id).await.unwrap();
            if current.status == RunStatus::Failed {
                break current;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    let usage = runtime.get_budget_usage(&run.id).await.unwrap().unwrap();
    assert_eq!(usage.model_dispatches, 1);
    assert_eq!(usage.tool_attempts, 1);
    assert_eq!(
        runtime
            .start_with_budget(request.clone(), spec.clone())
            .await
            .unwrap()
            .id,
        finished.id
    );
    assert!(matches!(
        runtime.start(request.clone()).await,
        Err(Error::Conflict(_))
    ));
    assert!(matches!(
        runtime
            .start_with_budget(
                request.clone(),
                BudgetSpec::new().with_max_model_dispatches(2)
            )
            .await,
        Err(Error::Conflict(_))
    ));
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
    drop(runtime);
    let reopened = Runtime::open(&path, registry(effects.clone()))
        .await
        .unwrap();
    assert_eq!(
        reopened.start_with_budget(request, spec).await.unwrap().id,
        run.id
    );
    assert_eq!(
        reopened
            .get_budget_usage(&run.id)
            .await
            .unwrap()
            .unwrap()
            .model_dispatches,
        1
    );
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    reopened.shutdown(Duration::from_secs(5)).await.unwrap();
}

#[tokio::test]
async fn invalid_budget_does_not_consume_request_or_thread() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(
        dir.path().join("invalid.sqlite"),
        registry(Arc::new(AtomicUsize::new(0))),
    )
    .await
    .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let request = StartRun::new(
        "retry",
        &thread.id,
        Target::new(TargetKind::Agent, "worker"),
        json!("go"),
    );
    assert!(matches!(
        runtime
            .start_with_budget(
                request.clone(),
                BudgetSpec::new().with_max_model_dispatches(0)
            )
            .await,
        Err(Error::Invalid(_))
    ));
    let run = runtime.start(request.clone()).await.unwrap();
    assert!(matches!(
        runtime
            .start_with_budget(request, BudgetSpec::new().with_max_model_dispatches(1))
            .await,
        Err(Error::Conflict(_))
    ));
    assert!(runtime.get_budget_usage(&run.id).await.unwrap().is_none());
    runtime.shutdown(Duration::from_secs(5)).await.unwrap();
}
