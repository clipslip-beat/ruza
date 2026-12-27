use ruza::{Registry, RunStatus, Runtime, StartRun, Target, TargetKind, Workflow, WorkflowNode};
use serde_json::json;
use std::time::Duration;

#[tokio::main]
async fn main() -> ruza::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut registry = Registry::new();
    registry.register_tool::<i64, bool, _>("positive", "1", false, |_, n| Ok(n > 0))?;
    registry.register_tool::<i64, i64, _>("double", "1", false, |_, n| Ok(n * 2))?;
    registry.register_tool::<i64, i64, _>("increment", "1", false, |_, n| Ok(n + 1))?;
    registry.register_tool::<i64, i64, _>("identity", "1", false, |_, n| Ok(n))?;
    let root = WorkflowNode::Branch {
        id: "choose".into(),
        predicate: Box::new(WorkflowNode::tool("predicate", "positive")),
        on_true: Box::new(WorkflowNode::Parallel {
            id: "calculate".into(),
            branches: vec![
                WorkflowNode::tool("double", "double"),
                WorkflowNode::tool("increment", "increment"),
            ],
            max_concurrency: 2,
        }),
        on_false: Box::new(WorkflowNode::tool("identity", "identity")),
    };
    registry.register_workflow(Workflow::new("composition", "1", root))?;
    let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry).await?;
    let thread = runtime.create_thread(None, None).await?;
    let run = runtime
        .start(StartRun::new(
            "example",
            thread.id,
            Target {
                kind: TargetKind::Workflow,
                id: "composition".into(),
                version: None,
            },
            json!(2),
        ))
        .await?;
    let mut notifications = runtime.subscribe();
    let output = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = runtime.get_run(&run.id).await?;
            match current.status {
                RunStatus::Success => return Ok(current.output),
                RunStatus::Failed
                | RunStatus::Canceled
                | RunStatus::Tripwire
                | RunStatus::OutcomeUnknown => {
                    return Err(ruza::Error::Conflict("example run did not complete".into()));
                }
                _ => {
                    let _ = notifications.recv().await;
                }
            }
        }
    })
    .await
    .map_err(|_| ruza::Error::Internal("example run timed out".into()))??;
    assert_eq!(output, Some(json!({"double":4,"increment":3})));
    runtime.shutdown(Duration::from_secs(5)).await?;
    println!(
        "workflow_composition verified (run {}): {}",
        run.id,
        serde_json::to_string(output.as_ref().unwrap())?
    );
    Ok(())
}
