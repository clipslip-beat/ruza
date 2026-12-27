use ruza::{Registry, RunStatus, Runtime, StartRun, Target, TargetKind, Workflow, WorkflowNode};
use serde_json::json;
use std::time::Duration;

#[tokio::main]
async fn main() -> ruza::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut registry = Registry::new();
    registry.register_tool::<i64, i64, _>("double", "1", false, |_, value| Ok(value * 2))?;
    registry.register_workflow(Workflow::new(
        "foreach",
        "1",
        WorkflowNode::sequence(
            "root",
            vec![
                WorkflowNode::map("extract", "/items"),
                WorkflowNode::for_each("each", WorkflowNode::tool("double", "double"), 2),
            ],
        ),
    ))?;
    let runtime = Runtime::open(dir.path().join("workspace.sqlite"), registry).await?;
    let thread = runtime.create_thread(None, None).await?;
    let run = runtime
        .start(StartRun::new(
            "example",
            thread.id,
            Target::new(TargetKind::Workflow, "foreach"),
            json!({"items":[1,2,3]}),
        ))
        .await?;
    let mut notifications = runtime.subscribe();
    let output = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = runtime.get_run(&run.id).await?;
            match current.status {
                RunStatus::Success => return Ok(current.completed_output()),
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
    assert_eq!(output, Some(json!([2, 4, 6])));
    runtime.shutdown(Duration::from_secs(5)).await?;
    println!(
        "workflow_foreach verified (run {}): {}",
        run.id,
        serde_json::to_string(output.as_ref().unwrap())?
    );
    Ok(())
}
