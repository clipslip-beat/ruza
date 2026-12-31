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

async fn terminal(runtime: &Runtime, id: &ruza::RunId) -> ruza::Run {
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let run = runtime.get_run(id).await.unwrap();
            if matches!(
                run.status,
                RunStatus::Success | RunStatus::Failed | RunStatus::OutcomeUnknown
            ) {
                return run;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn precondition_skips_body_and_checks_exit_after_last_allowed_body() {
    for (input, limit, expected, count) in [
        (3, 2, RunStatus::Success, 0),
        (0, 3, RunStatus::Success, 3),
        (0, 2, RunStatus::Failed, 2),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let body = TypedStep::<i64, i64>::new("body", "1", move |_, value| {
            observed.fetch_add(1, Ordering::SeqCst);
            Ok(value + 1)
        })
        .unwrap();
        let condition =
            TypedStep::<i64, bool>::new("condition", "1", |_, value| Ok(value < 3)).unwrap();
        let mut registry = Registry::new();
        registry.register_step(&body).unwrap();
        registry.register_step(&condition).unwrap();
        registry
            .register_workflow(Workflow::new(
                "loop",
                "1",
                WorkflowNode::while_loop(
                    "root",
                    condition.node("condition"),
                    body.node("body"),
                    limit,
                ),
            ))
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::open(dir.path().join("db.sqlite"), registry)
            .await
            .unwrap();
        let thread = runtime.create_thread(None, None).await.unwrap();
        let run = runtime
            .start(StartRun::new(
                "start",
                thread.id,
                Target::new(TargetKind::Workflow, "loop"),
                json!(input),
            ))
            .await
            .unwrap();
        let result = terminal(&runtime, &run.id).await;
        assert_eq!(result.status, expected);
        assert_eq!(calls.load(Ordering::SeqCst), count);
        if result.status == RunStatus::Success {
            assert_eq!(result.output, Some(json!(3)));
        }
        let nodes = runtime.nodes(&run.id).await.unwrap();
        assert_eq!(
            nodes
                .iter()
                .filter(|node| node.key.node_path.last().is_some_and(|id| id == "body"))
                .count(),
            count
        );
        runtime.shutdown(Duration::from_secs(3)).await.unwrap();
    }
}

#[tokio::test]
async fn invalid_precondition_fails_without_dispatching_body() {
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let body = TypedStep::<i64, i64>::new("body", "1", move |_, value| {
        observed.fetch_add(1, Ordering::SeqCst);
        Ok(value)
    })
    .unwrap();
    let condition =
        TypedStep::<i64, String>::new("condition", "1", |_, _| Ok("true".into())).unwrap();
    let mut registry = Registry::new();
    registry.register_step(&body).unwrap();
    registry.register_step(&condition).unwrap();
    registry
        .register_workflow(Workflow::new(
            "loop",
            "1",
            WorkflowNode::while_loop("root", condition.node("condition"), body.node("body"), 1),
        ))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(dir.path().join("db.sqlite"), registry)
        .await
        .unwrap();
    let thread = runtime.create_thread(None, None).await.unwrap();
    let run = runtime
        .start(StartRun::new(
            "start",
            thread.id,
            Target::new(TargetKind::Workflow, "loop"),
            json!(0),
        ))
        .await
        .unwrap();
    assert_eq!(terminal(&runtime, &run.id).await.status, RunStatus::Failed);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    runtime.shutdown(Duration::from_secs(3)).await.unwrap();
}
