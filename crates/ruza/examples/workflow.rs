use ruza::{Registry, RunStatus, Runtime, StartRun, Target, TargetKind, Workflow, WorkflowNode};
use serde_json::json;
use std::time::Duration;

#[tokio::main]
async fn main() -> ruza::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut registry = Registry::new();
    registry.register_tool::<String, String, _>("uppercase", "1", true, |_, input| {
        Ok(input.to_uppercase())
    })?;
    registry.register_workflow(Workflow {
        id: "example".into(),
        version: "1".into(),
        state: None,
        root: WorkflowNode::Sequence {
            id: "root".into(),
            steps: vec![WorkflowNode::Tool {
                id: "uppercase".into(),
                tool_id: "uppercase".into(),
                retry: Default::default(),
            }],
        },
    })?;
    let runtime = Runtime::open(dir.path().join("ruza-example.sqlite"), registry).await?;
    let thread = runtime.create_thread(Some("example".into()), None).await?;
    let run = runtime
        .start(StartRun {
            request_id: uuid::Uuid::new_v4().to_string(),
            request_context: serde_json::json!({}),
            thread_id: thread.id,
            target: Target {
                kind: TargetKind::Workflow,
                version: None,
                id: "example".into(),
            },
            input: json!("hello"),
            retrieval_refs: Vec::new(),
            context_window: Default::default(),
        })
        .await?;
    let mut wake = runtime.subscribe();
    loop {
        let current = runtime.get_run(&run.id).await?;
        match current.status {
            RunStatus::Suspended => {
                runtime
                    .approve_tool_call(
                        &run.id,
                        &current
                            .pending_approvals
                            .into_iter()
                            .next()
                            .unwrap()
                            .call_id,
                    )
                    .await?;
            }
            RunStatus::Success => {
                println!("{}", current.output.unwrap());
                break;
            }
            RunStatus::Failed
            | RunStatus::Canceled
            | RunStatus::Tripwire
            | RunStatus::OutcomeUnknown => {
                eprintln!("{:?}", current.status);
                break;
            }
            _ => {
                let _ = wake.recv().await;
            }
        }
    }
    runtime.shutdown(Duration::from_secs(5)).await?;
    Ok(())
}
