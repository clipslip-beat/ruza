use ruza::{Registry, RunStatus, Runtime, StartRun, Target, TargetKind, Workflow, WorkflowNode};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::sync::{Notify, mpsc};

fn request(thread_id: &str, id: &str) -> StartRun {
    StartRun::new(
        id,
        thread_id,
        Target::new(TargetKind::Workflow, "flow"),
        json!(id),
    )
}

#[tokio::test]
async fn independent_runs_cancel_and_shutdown_without_crossing() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let dir = tempfile::tempdir().unwrap();
        let (entered_tx, mut entered_rx) = mpsc::unbounded_channel();
        let (cancelled_tx, mut cancelled_rx) = mpsc::unbounded_channel();
        let release = Arc::new(Notify::new());
        let mut registry = Registry::new();
        let release_tool = release.clone();
        registry
            .register_async_tool::<String, String, _, _>(
                "tool",
                "1",
                false,
                move |context, input| {
                    let entered = entered_tx.clone();
                    let cancelled = cancelled_tx.clone();
                    let release = release_tool.clone();
                    async move {
                        entered.send(input.clone()).unwrap();
                        tokio::select! {
                            _ = context.cancelled() => {
                                cancelled.send(input).unwrap();
                                Err(ruza::Error::Internal("tool outcome unknown".into()))
                            }
                            _ = release.notified() => Ok(input),
                        }
                    }
                },
            )
            .unwrap();
        registry
            .register_workflow(Workflow {
                state: None,
                id: "flow".into(),
                version: "1".into(),
                root: WorkflowNode::Sequence {
                    id: "root".into(),
                    steps: vec![WorkflowNode::tool("step", "tool")],
                },
            })
            .unwrap();
        let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry)
            .await
            .unwrap();
        let thread_a = runtime.create_thread(None, None).await.unwrap();
        let thread_b = runtime.create_thread(None, None).await.unwrap();
        let subscriber = runtime.subscribe();
        let a = runtime.start(request(&thread_a.id, "a")).await.unwrap();
        let b = runtime.start(request(&thread_b.id, "b")).await.unwrap();
        let mut entered = vec![
            entered_rx.recv().await.unwrap(),
            entered_rx.recv().await.unwrap(),
        ];
        entered.sort();
        assert_eq!(entered, ["a", "b"]);
        assert!(matches!(
            runtime.start(request(&thread_a.id, "conflict")).await,
            Err(ruza::Error::ThreadBusy)
        ));
        drop(subscriber);
        assert_eq!(
            runtime.cancel(&a.id).await.unwrap().status,
            RunStatus::OutcomeUnknown
        );
        assert_eq!(cancelled_rx.recv().await.as_deref(), Some("a"));
        assert_eq!(
            runtime.get_run(&b.id).await.unwrap().status,
            RunStatus::Running
        );
        release.notify_one();
        loop {
            let run = runtime.get_run(&b.id).await.unwrap();
            if run.status == RunStatus::Success {
                assert_eq!(run.output, Some(json!("b")));
                break;
            }
            tokio::task::yield_now().await;
        }
        runtime.shutdown(Duration::from_secs(2)).await.unwrap();
        assert_eq!(
            runtime.get_run(&a.id).await.unwrap().status,
            RunStatus::OutcomeUnknown
        );
        assert_eq!(
            runtime.get_run(&b.id).await.unwrap().status,
            RunStatus::Success
        );
        assert!(matches!(
            runtime.start(request(&thread_b.id, "after-shutdown")).await,
            Err(ruza::Error::ShuttingDown)
        ));
        assert!(cancelled_rx.try_recv().is_err());
    })
    .await
    .expect("concurrent run test timed out");
}
