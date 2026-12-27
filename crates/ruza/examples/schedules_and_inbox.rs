//! Durable schedules and the per-thread inbox, offline:
//! `cargo run --locked -p ruza --example schedules_and_inbox`.

use ruza::{
    AgentDefinition, AgentModel, DefinitionKind, DefinitionRef, Registry, RunStatus, Runtime,
    ScriptedTurn, StartRun, Target, TargetKind, Workflow, WorkflowNode,
    harness::{ScheduleSpec, ScheduleTrigger, ThreadInboxStatus},
};
use serde_json::{Value, json};
use std::time::Duration;

async fn wait_until<T, F, Fut>(what: &str, mut check: F) -> ruza::Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = ruza::Result<Option<T>>>,
{
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(value) = check().await? {
                return Ok(value);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .map_err(|_| ruza::Error::Internal(format!("timed out waiting for {what}")))?
}

#[tokio::main]
async fn main() -> ruza::Result<()> {
    let mut registry = Registry::new();
    registry.register_tool::<Value, Value, _>("heartbeat", "1", false, |_, input| Ok(input))?;
    registry.register_workflow(Workflow::new(
        "heartbeat",
        "1",
        WorkflowNode::tool("beat", "heartbeat"),
    ))?;
    // An agent whose first reply needs approval, so its thread stays busy until a decision.
    registry.register_tool::<Value, Value, _>("deploy", "1", true, |_, input| Ok(input))?;
    registry.register_agent(
        AgentDefinition::new(
            "operator",
            "1",
            AgentModel::Scripted {
                turns: vec![
                    ScriptedTurn::tool_call("deploy-call", "deploy", json!({"service": "api"})),
                    ScriptedTurn::text("Deployed."),
                ],
            },
        )
        .with_tools(["deploy"]),
    )?;

    let directory = tempfile::tempdir()?;
    let runtime = Runtime::open(directory.path().join("schedules.sqlite"), registry).await?;

    // Schedules: each due tick becomes exactly one task and run, even across restarts.
    // `Once { at }` and five-field `Cron { expression, offset_minutes }` triggers work the same way.
    let schedule = runtime
        .create_schedule(ScheduleSpec::new(
            "heartbeat-every-200ms",
            DefinitionRef {
                kind: DefinitionKind::Workflow,
                id: "heartbeat".into(),
                version: "1".into(),
            },
            json!({"source": "schedule"}),
            ScheduleTrigger::Interval {
                every_ms: 200,
                start_at: None,
            },
        ))
        .await?;
    let rt = &runtime;
    let schedule_id = schedule.id.as_str();
    let fires = wait_until("two schedule ticks", move || async move {
        let fires = rt.list_schedule_fires(schedule_id).await?;
        Ok((fires.iter().filter(|fire| fire.task_id.is_some()).count() >= 2).then_some(fires))
    })
    .await?;
    for fire in &fires {
        println!("tick {} -> {}", fire.scheduled_for, fire.outcome);
    }
    // Pausing stops future ticks; resuming continues from the next due time.
    runtime.pause_schedule(&schedule.id).await?;

    // Inbox: a thread runs one request at a time. While the operator waits for approval,
    // a new message for the same thread queues instead of failing with a conflict.
    let thread = runtime.create_thread(None, None).await?;
    let operator = || Target::new(TargetKind::Agent, "operator");
    let first = runtime
        .start(StartRun::new(
            "deploy-1",
            &thread.id,
            operator(),
            json!("Deploy the API"),
        ))
        .await?;
    let first_id = first.id.as_str();
    let pending = wait_until("the approval request", move || async move {
        let run = rt.get_run(first_id).await?;
        Ok(run
            .pending_approvals
            .first()
            .map(|approval| approval.call_id.clone()))
    })
    .await?;
    let queued = runtime
        .enqueue_thread_message(StartRun::new(
            "deploy-2",
            &thread.id,
            operator(),
            json!("Deploy the API again"),
        ))
        .await?;
    println!("second request is {:?}", queued.status);

    // Approving lets the first run finish; the queued request is then dispatched in order.
    runtime.approve_tool_call(&first.id, &pending).await?;
    let (thread_id, queued_id) = (thread.id.as_str(), queued.id.as_str());
    let dispatched = wait_until("the queued request", move || async move {
        let items = rt.list_thread_inbox(thread_id).await?;
        Ok(items
            .into_iter()
            .find(|item| item.id == queued_id && item.status == ThreadInboxStatus::Dispatched))
    })
    .await?;
    let first = runtime.get_run(&first.id).await?;
    println!(
        "first run {:?}; queued request started run {}",
        first.status,
        dispatched.run_id.unwrap_or_default()
    );
    if first.status != RunStatus::Success {
        return Err(ruza::Error::Internal(
            "the first run did not succeed".into(),
        ));
    }
    runtime.shutdown(Duration::from_secs(5)).await?;
    Ok(())
}
